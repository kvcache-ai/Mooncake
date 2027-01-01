#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <thread>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "common/network.h"
#include "master_admin_service.h"
#include "master_service.h"
#include "segment/status.h"
#include "segment/usage.h"
#include "rpc_service.h"
#include "types.h"
#include "master_config.h"
#include "master_metric_manager.h"
#include "version.h"

namespace mooncake::test {

class MasterMetricsTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int http_status;
        std::string body;
    };

    void SetUp() override {
        google::InitGoogleLogging("MasterMetricsTest");
        FLAGS_logtostderr = true;
    }

    std::vector<Replica::Descriptor> replica_list;

    void TearDown() override { google::ShutdownGoogleLogging(); }

    HttpResponse FetchUrl(int port, const std::string& path) {
        coro_http::coro_http_client client;
        auto result =
            client.get("http://127.0.0.1:" + std::to_string(port) + path);
        return {result.status, std::string(result.resp_body)};
    }
};

TEST_F(MasterMetricsTest, InitialStatusTest) {
    auto& metrics = MasterMetricManager::instance();

    // Mem Storage Metrics
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_total_mem_capacity(), 0);

    // File Storage Metrics
    ASSERT_EQ(metrics.get_allocated_file_size(), 0);
    ASSERT_EQ(metrics.get_total_file_capacity(), 0);
    ASSERT_DOUBLE_EQ(metrics.get_global_file_used_ratio(), 0.0);

    // Key/Value Metrics
    ASSERT_EQ(metrics.get_key_count(), 0);

    // Offload Queue Backlog Metrics
    ASSERT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    ASSERT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    ASSERT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);
    EXPECT_NE(metrics.serialize_metrics().find(
                  "master_offload_queue_queued_objects 0\n"),
              std::string::npos);
    EXPECT_NE(metrics.serialize_metrics().find(
                  "master_offload_queue_queued_bytes 0\n"),
              std::string::npos);
    EXPECT_NE(metrics.serialize_metrics().find(
                  "master_offload_queue_oldest_pending_age_ms 0\n"),
              std::string::npos);

    // Operation Statistics
    ASSERT_EQ(metrics.get_put_start_requests(), 0);
    ASSERT_EQ(metrics.get_put_start_object_already_exists(), 0);
    EXPECT_NE(metrics.serialize_metrics().find(
                  "master_put_start_object_already_exists_total 0\n"),
              std::string::npos);
    ASSERT_EQ(metrics.get_put_start_failures(), 0);
    ASSERT_EQ(metrics.get_put_start_alloc_failures(), 0);
    ASSERT_EQ(metrics.get_put_start_partial_allocations(), 0);
    ASSERT_EQ(metrics.get_put_end_requests(), 0);
    ASSERT_EQ(metrics.get_put_end_failures(), 0);
    ASSERT_EQ(metrics.get_put_revoke_requests(), 0);
    ASSERT_EQ(metrics.get_put_revoke_failures(), 0);
    ASSERT_EQ(metrics.get_get_replica_list_requests(), 0);
    ASSERT_EQ(metrics.get_get_replica_list_failures(), 0);
    ASSERT_EQ(metrics.get_exist_key_requests(), 0);
    ASSERT_EQ(metrics.get_exist_key_failures(), 0);
    ASSERT_EQ(metrics.get_remove_requests(), 0);
    ASSERT_EQ(metrics.get_remove_failures(), 0);
    ASSERT_EQ(metrics.get_remove_all_requests(), 0);
    ASSERT_EQ(metrics.get_remove_all_failures(), 0);
    ASSERT_EQ(metrics.get_mount_segment_requests(), 0);
    ASSERT_EQ(metrics.get_mount_segment_failures(), 0);
    ASSERT_EQ(metrics.get_unmount_segment_requests(), 0);
    ASSERT_EQ(metrics.get_unmount_segment_failures(), 0);

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    ASSERT_EQ(metrics.get_copy_start_requests(), 0);
    ASSERT_EQ(metrics.get_copy_start_failures(), 0);
    ASSERT_EQ(metrics.get_copy_end_requests(), 0);
    ASSERT_EQ(metrics.get_copy_end_failures(), 0);
    ASSERT_EQ(metrics.get_copy_revoke_requests(), 0);
    ASSERT_EQ(metrics.get_copy_revoke_failures(), 0);
    ASSERT_EQ(metrics.get_move_start_requests(), 0);
    ASSERT_EQ(metrics.get_move_start_failures(), 0);
    ASSERT_EQ(metrics.get_move_end_requests(), 0);
    ASSERT_EQ(metrics.get_move_end_failures(), 0);
    ASSERT_EQ(metrics.get_move_revoke_requests(), 0);
    ASSERT_EQ(metrics.get_move_revoke_failures(), 0);

    // Eviction Metrics
    ASSERT_EQ(metrics.get_eviction_success(), 0);
    ASSERT_EQ(metrics.get_eviction_attempts(), 0);
    ASSERT_EQ(metrics.get_evicted_key_count(), 0);
    ASSERT_EQ(metrics.get_evicted_size(), 0);

    // Batch RPC Metrics
    ASSERT_EQ(metrics.get_batch_exist_key_requests(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_failures(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_items(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_failed_items(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_requests(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failures(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_items(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failed_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_requests(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_object_already_exists(), 0);
    EXPECT_NE(metrics.serialize_metrics().find(
                  "master_batch_put_start_object_already_exists_total 0\n"),
              std::string::npos);
    ASSERT_EQ(metrics.get_batch_put_start_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_failed_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_requests(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_failed_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_requests(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_items(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_failed_items(), 0);

    // PutStart Discard Metrics
    ASSERT_EQ(metrics.get_put_start_discard_cnt(), 0);
    ASSERT_EQ(metrics.get_put_start_release_cnt(), 0);
    ASSERT_EQ(metrics.get_put_start_discarded_staging_size(), 0);
}

TEST_F(MasterMetricsTest, ClientOffboardingMetricsAreExported) {
    auto& metrics = MasterMetricManager::instance();
    metrics.inc_client_offboarding_alert();
    const auto serialized = metrics.serialize_metrics();

    EXPECT_NE(serialized.find("master_client_liveness_active_clients"),
              std::string::npos);
    EXPECT_NE(serialized.find("master_client_offboarding_queue_depth"),
              std::string::npos);
    EXPECT_NE(serialized.find("master_client_offboarding_retries_total"),
              std::string::npos);
    EXPECT_NE(serialized.find("master_client_offboarding_alerts_total"),
              std::string::npos);
}

TEST_F(MasterMetricsTest, BasicRequestTest) {
    const uint64_t default_kv_lease_ttl = 100;
    auto& metrics = MasterMetricManager::instance();
    // Use a wrapped master service to test the metrics manager
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = default_kv_lease_ttl;
    service_config.enable_metric_reporting = true;
    WrappedMasterService service_(service_config);
    ASSERT_EQ(ErrorCode::OK, service_.Start());

    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;
    std::string segment_name = "test_segment";
    UUID segment_id = generate_uuid();
    Segment segment;
    segment.id = segment_id;
    segment.name = segment_name;
    segment.base = kBufferAddress;
    segment.size = kSegmentSize;
    UUID client_id = generate_uuid();

    std::string key = "test_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    // Allocation gauges are an observability projection, so refresh them from
    // the authoritative service snapshot before every storage assertion.
    auto refresh_storage = [&] {
        metrics.project_storage_usage(service_.GetStorageUsageSnapshot());
    };

    // Test MountSegment request
    auto mount_result = service_.MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_total_mem_capacity(), kSegmentSize);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);
    ASSERT_EQ(metrics.get_segment_total_mem_capacity(segment.name),
              kSegmentSize);
    ASSERT_EQ(metrics.get_mount_segment_requests(), 1);
    ASSERT_EQ(metrics.get_mount_segment_failures(), 0);

    // Test PutStart and PutRevoke request
    auto put_start_result1 =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result1.has_value());
    ASSERT_EQ(metrics.get_key_count(), 1);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), value_length);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name),
              value_length);
    ASSERT_EQ(metrics.get_put_start_requests(), 1);
    ASSERT_EQ(metrics.get_put_start_failures(), 0);
    auto put_revoke_result =
        service_.PutRevoke(client_id, key, ReplicaType::MEMORY);
    ASSERT_TRUE(put_revoke_result.has_value());
    ASSERT_EQ(metrics.get_key_count(), 0);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);
    ASSERT_EQ(metrics.get_put_revoke_requests(), 1);
    ASSERT_EQ(metrics.get_put_revoke_failures(), 0);

    // Test PutStart and PutEnd request
    auto put_start_result2 =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result2.has_value());
    ASSERT_EQ(metrics.get_key_count(), 1);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), value_length);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name),
              value_length);
    ASSERT_EQ(metrics.get_put_start_requests(), 2);
    ASSERT_EQ(metrics.get_put_start_failures(), 0);
    auto put_end_result = service_.PutEnd(
        client_id, ObjectMeta{key, std::nullopt}, ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());
    ASSERT_EQ(metrics.get_key_count(), 1);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), value_length);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name),
              value_length);
    ASSERT_EQ(metrics.get_put_end_requests(), 1);
    ASSERT_EQ(metrics.get_put_end_failures(), 0);

    // Test ExistKey request
    auto exist_result = service_.ExistKey(key, "default");
    ASSERT_TRUE(exist_result.has_value() && exist_result.value());
    ASSERT_EQ(metrics.get_exist_key_requests(), 1);
    ASSERT_EQ(metrics.get_exist_key_failures(), 0);

    // Test GetReplicaList request
    auto get_replica_result = service_.GetReplicaList(key, "default");
    ASSERT_TRUE(get_replica_result.has_value());
    ASSERT_EQ(metrics.get_get_replica_list_requests(), 1);
    ASSERT_EQ(metrics.get_get_replica_list_failures(), 0);

    // Test Remove request
    std::this_thread::sleep_for(
        std::chrono::milliseconds(default_kv_lease_ttl));
    auto remove_result = service_.Remove(key, "default");
    ASSERT_TRUE(remove_result.has_value());
    ASSERT_EQ(metrics.get_remove_requests(), 1);
    ASSERT_EQ(metrics.get_remove_failures(), 0);
    ASSERT_EQ(metrics.get_key_count(), 0);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);

    // Test RemoveAll request
    auto put_start_result3 =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result3.has_value());
    auto put_end_result2 = service_.PutEnd(
        client_id, ObjectMeta{key, std::nullopt}, ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result2.has_value());
    ASSERT_EQ(metrics.get_key_count(), 1);
    ASSERT_EQ(1, service_.RemoveAll());
    ASSERT_EQ(metrics.get_remove_all_requests(), 1);
    ASSERT_EQ(metrics.get_remove_all_failures(), 0);
    ASSERT_EQ(metrics.get_key_count(), 0);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);

    // Test UnmountSegment request
    auto put_start_result4 =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result4.has_value());
    auto put_end_result3 = service_.PutEnd(
        client_id, ObjectMeta{key, std::nullopt}, ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result3.has_value());
    auto unmount_result = service_.UnmountSegment(segment_id, client_id);
    ASSERT_TRUE(unmount_result.has_value());
    ASSERT_EQ(metrics.get_unmount_segment_requests(), 1);
    ASSERT_EQ(metrics.get_unmount_segment_failures(), 0);
    ASSERT_EQ(metrics.get_total_mem_capacity(), 0);
    ASSERT_EQ(metrics.get_segment_total_mem_capacity(segment.name), 0);

    // Unmount removes the segment from the projection immediately; the
    // background cleanup worker still has to drop the invalid replica
    // metadata.
    const auto cleanup_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (metrics.get_key_count() != 0 &&
           std::chrono::steady_clock::now() < cleanup_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_EQ(metrics.get_key_count(), 0);
    refresh_storage();
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);
}

TEST_F(MasterMetricsTest, ServiceTeardownReleasesSegmentCapacity) {
    auto& metrics = MasterMetricManager::instance();
    const int64_t capacity_before = metrics.get_total_mem_capacity();

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "teardown_test_segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    UUID client_id = generate_uuid();

    {
        WrappedMasterServiceConfig service_config;
        service_config.default_kv_lease_ttl = 100;
        service_config.enable_metric_reporting = false;
        WrappedMasterService service(service_config);
        ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
        ASSERT_EQ(metrics.get_total_mem_capacity(),
                  capacity_before + static_cast<int64_t>(segment.size));
        ASSERT_EQ(metrics.get_segment_total_mem_capacity(segment.name),
                  static_cast<int64_t>(segment.size));
    }

    // Destroying the service while the segment is still mounted (as happens
    // when a master loses leadership) must release the segment's capacity
    // contribution; MasterMetricManager outlives the service instance.
    ASSERT_EQ(metrics.get_total_mem_capacity(), capacity_before);
    ASSERT_EQ(metrics.get_segment_total_mem_capacity(segment.name), 0);
}

TEST_F(MasterMetricsTest, CalcCacheStatsTest) {
    const uint64_t default_kv_lease_ttl = 100;
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;

    // These values are part of the RPC/API contract. New enum entries should
    // be appended instead of renumbering existing values.
    ASSERT_EQ(static_cast<int>(CacheHitStat::MEMORY_HITS), 0);
    ASSERT_EQ(static_cast<int>(CacheHitStat::SSD_HITS), 1);
    ASSERT_EQ(static_cast<int>(CacheHitStat::MEMORY_TOTAL), 2);
    ASSERT_EQ(static_cast<int>(CacheHitStat::SSD_TOTAL), 3);
    ASSERT_EQ(static_cast<int>(CacheHitStat::MEMORY_HIT_RATE), 4);
    ASSERT_EQ(static_cast<int>(CacheHitStat::SSD_HIT_RATE), 5);
    ASSERT_EQ(static_cast<int>(CacheHitStat::OVERALL_HIT_RATE), 6);
    ASSERT_EQ(static_cast<int>(CacheHitStat::VALID_GET_RATE), 7);

    auto round_to_2 = [](double value) {
        return std::round(value * 100.0) / 100.0;
    };
    auto expected_ratio = [&round_to_2](double hits, double total) {
        return total > 0.0 ? round_to_2(hits / total) : 0.0;
    };
    auto expect_aliases =
        [](const MasterMetricManager::CacheHitStatDict& stats) {
            ASSERT_EQ(stats.at(CacheHitStat::MEMORY_CURRENT_CACHED_OBJECTS),
                      stats.at(CacheHitStat::MEMORY_TOTAL));
            ASSERT_EQ(stats.at(CacheHitStat::SSD_CURRENT_CACHED_OBJECTS),
                      stats.at(CacheHitStat::SSD_TOTAL));
            ASSERT_EQ(
                stats.at(CacheHitStat::MEMORY_HITS_PER_CURRENT_CACHED_OBJECT),
                stats.at(CacheHitStat::MEMORY_HIT_RATE));
            ASSERT_EQ(
                stats.at(CacheHitStat::SSD_HITS_PER_CURRENT_CACHED_OBJECT),
                stats.at(CacheHitStat::SSD_HIT_RATE));
            ASSERT_EQ(
                stats.at(CacheHitStat::OVERALL_HITS_PER_CURRENT_CACHED_OBJECT),
                stats.at(CacheHitStat::OVERALL_HIT_RATE));
        };
    auto expect_reuse_ratios =
        [&expected_ratio](const MasterMetricManager::CacheHitStatDict& stats) {
            const double memory_hits = stats.at(CacheHitStat::MEMORY_HITS);
            const double ssd_hits = stats.at(CacheHitStat::SSD_HITS);
            const double memory_total = stats.at(CacheHitStat::MEMORY_TOTAL);
            const double ssd_total = stats.at(CacheHitStat::SSD_TOTAL);
            ASSERT_EQ(stats.at(CacheHitStat::MEMORY_HIT_RATE),
                      expected_ratio(memory_hits, memory_total));
            ASSERT_EQ(stats.at(CacheHitStat::SSD_HIT_RATE),
                      expected_ratio(ssd_hits, ssd_total));
            ASSERT_EQ(stats.at(CacheHitStat::OVERALL_HIT_RATE),
                      expected_ratio(memory_hits + ssd_hits,
                                     memory_total + ssd_total));
        };
    // Use a wrapped master service to test the metrics manager
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = default_kv_lease_ttl;
    service_config.enable_metric_reporting = true;
    WrappedMasterService service_(service_config);
    ASSERT_EQ(ErrorCode::OK, service_.Start());

    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;
    std::string segment_name = "test_segment";
    UUID segment_id = generate_uuid();
    Segment segment;
    segment.id = segment_id;
    segment.name = segment_name;
    segment.base = kBufferAddress;
    segment.size = kSegmentSize;
    UUID client_id = generate_uuid();

    std::string key = "test_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    // MasterMetricManager is a process-wide singleton and these counters do
    // not have reset APIs, so assert deltas from the current baseline.
    const auto base_stats = metrics.calculate_cache_stats();
    expect_aliases(base_stats);
    expect_reuse_ratios(base_stats);

    const double base_memory_hits = base_stats.at(CacheHitStat::MEMORY_HITS);
    const double base_memory_total = base_stats.at(CacheHitStat::MEMORY_TOTAL);
    const double base_valid_get_rate =
        base_stats.at(CacheHitStat::VALID_GET_RATE);

    auto mount_result = service_.MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());
    auto put_start_result1 =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result1.has_value());
    auto put_end_result1 = service_.PutEnd(
        client_id, ObjectMeta{key, std::nullopt}, ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result1.has_value());
    auto stats_dict = metrics.calculate_cache_stats();

    expect_aliases(stats_dict);
    expect_reuse_ratios(stats_dict);
    ASSERT_EQ(stats_dict[CacheHitStat::MEMORY_HITS], base_memory_hits);
    ASSERT_EQ(stats_dict[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);

    auto get_replica_result = service_.GetReplicaList(key, "default");
    ASSERT_TRUE(get_replica_result.has_value());
    stats_dict = metrics.calculate_cache_stats();
    expect_aliases(stats_dict);
    expect_reuse_ratios(stats_dict);
    ASSERT_EQ(stats_dict[CacheHitStat::MEMORY_HITS], base_memory_hits + 1);
    ASSERT_EQ(stats_dict[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    ASSERT_GE(stats_dict[CacheHitStat::VALID_GET_RATE], base_valid_get_rate);
    ASSERT_LE(stats_dict[CacheHitStat::VALID_GET_RATE], 1.0);

    // This value is not a bounded hit ratio: hits are cumulative while cached
    // objects are a current gauge.
    // Keep fetching until cumulative hits exceed current cached objects.
    const auto extra_gets = std::max<int64_t>(
        1, static_cast<int64_t>(stats_dict[CacheHitStat::MEMORY_TOTAL] -
                                stats_dict[CacheHitStat::MEMORY_HITS]) +
               1);
    for (int64_t i = 0; i < extra_gets; ++i) {
        get_replica_result = service_.GetReplicaList(key, "default");
        ASSERT_TRUE(get_replica_result.has_value());
    }
    stats_dict = metrics.calculate_cache_stats();
    expect_aliases(stats_dict);
    expect_reuse_ratios(stats_dict);
    ASSERT_GT(stats_dict[CacheHitStat::MEMORY_HITS_PER_CURRENT_CACHED_OBJECT],
              1.0);

    std::this_thread::sleep_for(
        std::chrono::milliseconds(default_kv_lease_ttl));
    auto remove_result = service_.Remove(key, "default");
    ASSERT_TRUE(remove_result.has_value());
}

TEST_F(MasterMetricsTest, AdminServerExposesStandbyStateWithoutService) {
    TieredStorageUsageSnapshot stale_storage;
    stale_storage.memory.used_bytes = 4096;
    stale_storage.memory.capacity_bytes = 8192;
    stale_storage.memory.segments["stale_leader_segment"] = {4096, 8192};
    auto& metrics = MasterMetricManager::instance();
    metrics.project_storage_usage(stale_storage);
    ASSERT_EQ(metrics.get_allocated_mem_size(), 4096);

    const int http_port = getFreeTcpPort();
    MasterAdminServer admin_server(static_cast<uint16_t>(http_port),
                                   /*enable_metric_reporting=*/false);
    ASSERT_TRUE(admin_server.Start());
    admin_server.SetRuntimeState(ha::MasterRuntimeState::kStandby);
    admin_server.SetObservedLeader(ha::MasterView{
        .leader_address = "127.0.0.1:19000",
        .view_version = 7,
    });

    auto role_resp = FetchUrl(http_port, "/role");
    EXPECT_EQ(role_resp.http_status, 200);
    EXPECT_EQ(role_resp.body, "standby");

    auto status_resp = FetchUrl(http_port, "/ha_status");
    EXPECT_EQ(status_resp.http_status, 200);
    EXPECT_EQ(status_resp.body, "standby");

    auto metrics_resp = FetchUrl(http_port, "/metrics");
    EXPECT_EQ(metrics_resp.http_status, 200);
    EXPECT_EQ(metrics.get_allocated_mem_size(), 0);
    EXPECT_EQ(metrics.get_total_mem_capacity(), 0);
    EXPECT_EQ(metrics.get_segment_allocated_mem_size("stale_leader_segment"),
              0);
    EXPECT_EQ(metrics.get_segment_total_mem_capacity("stale_leader_segment"),
              0);
    EXPECT_EQ(metrics_resp.body.find("stale_leader_segment"),
              std::string::npos);

    auto leader_resp = FetchUrl(http_port, "/leader");
    EXPECT_EQ(leader_resp.http_status, 200);
    EXPECT_NE(leader_resp.body.find("\"present\":true"), std::string::npos);
    EXPECT_NE(leader_resp.body.find("127.0.0.1:19000"), std::string::npos);
    EXPECT_NE(leader_resp.body.find("\"view_version\":7"), std::string::npos);

    auto segments_resp = FetchUrl(http_port, "/get_all_segments");
    EXPECT_EQ(segments_resp.http_status, 503);
    EXPECT_NE(segments_resp.body.find("service plane is not active"),
              std::string::npos);

    auto detail_resp = FetchUrl(http_port, "/get_segments_detail");
    EXPECT_EQ(detail_resp.http_status, 503);
    EXPECT_NE(detail_resp.body.find("service plane is not active"),
              std::string::npos);

    admin_server.Stop();
}

TEST_F(MasterMetricsTest, ProjectStorageUsageRemovesAbsentSegmentLabels) {
    auto& metrics = MasterMetricManager::instance();
    const std::string mem_segment = "projected_removed_mem_segment";
    const std::string nof_segment = "projected_removed_nof_segment";

    TieredStorageUsageSnapshot snapshot;
    snapshot.memory.used_bytes = 4096;
    snapshot.memory.capacity_bytes = 8192;
    snapshot.memory.segments[mem_segment] = {4096, 8192};
    snapshot.nof.used_bytes = 1024;
    snapshot.nof.capacity_bytes = 4096;
    snapshot.nof.segments[nof_segment] = {1024, 4096};
    metrics.project_storage_usage(snapshot);

    const std::string with_labels = metrics.serialize_metrics();
    EXPECT_NE(with_labels.find("segment=\"" + mem_segment + "\""),
              std::string::npos);
    EXPECT_NE(with_labels.find("segment=\"" + nof_segment + "\""),
              std::string::npos);

    metrics.project_storage_usage({});
    const std::string after = metrics.serialize_metrics();
    EXPECT_EQ(after.find("segment=\"" + mem_segment + "\""), std::string::npos);
    EXPECT_EQ(after.find("segment=\"" + nof_segment + "\""), std::string::npos);
    EXPECT_EQ(metrics.get_allocated_mem_size(), 0);
    EXPECT_EQ(metrics.get_total_mem_capacity(), 0);
    EXPECT_EQ(metrics.get_allocated_nof_size(), 0);
    EXPECT_EQ(metrics.get_total_nof_capacity(), 0);
}

TEST_F(MasterMetricsTest, ProjectStorageUsageExposesDfsAllocatorGauges) {
    auto& metrics = MasterMetricManager::instance();

    TieredStorageUsageSnapshot snapshot;
    snapshot.dfs.enabled = true;
    snapshot.dfs.used_bytes = 12288;
    snapshot.dfs.capacity_bytes = 65536;
    snapshot.dfs.file_count = 4;
    metrics.project_storage_usage(snapshot);

    EXPECT_EQ(metrics.get_dfs_allocated_bytes(), 12288);
    EXPECT_EQ(metrics.get_dfs_total_capacity(), 65536);
    EXPECT_EQ(metrics.get_dfs_file_count(), 4);

    const std::string serialized = metrics.serialize_metrics();
    EXPECT_NE(serialized.find("master_dfs_allocated_bytes"), std::string::npos);
    EXPECT_NE(serialized.find("master_dfs_total_capacity_bytes"),
              std::string::npos);
    EXPECT_NE(serialized.find("master_dfs_file_count"), std::string::npos);

    // An empty snapshot (DFS disabled) resets the gauges to zero.
    metrics.project_storage_usage({});
    EXPECT_EQ(metrics.get_dfs_allocated_bytes(), 0);
    EXPECT_EQ(metrics.get_dfs_total_capacity(), 0);
    EXPECT_EQ(metrics.get_dfs_file_count(), 0);
}

TEST_F(MasterMetricsTest, AdminServerRoutesServiceEndpointsWhenAvailable) {
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 100;
    service_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(service_config);

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "admin_test_segment";
    segment.base = 0x300000000;
    segment.size = 8 * 1024 * 1024;
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    ReplicateConfig config;
    config.replica_num = 1;
    constexpr size_t kAllocationSize = 4096;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "admin_metrics_projection_key",
                               kAllocationSize, config)
                    .has_value());

    const int http_port = getFreeTcpPort();
    MasterAdminServer admin_server(static_cast<uint16_t>(http_port),
                                   /*enable_metric_reporting=*/false);
    ASSERT_TRUE(admin_server.Start());
    admin_server.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin_server.SetServiceDelegate(service);
    admin_server.SetServiceAvailable(true);

    auto& metrics = MasterMetricManager::instance();
    metrics.reset_allocated_mem_size();
    metrics.reset_total_mem_capacity();
    metrics.reset_segment_allocated_mem_size(segment.name);
    metrics.reset_segment_total_mem_capacity(segment.name);
    ASSERT_EQ(metrics.get_allocated_mem_size(), 0);
    ASSERT_EQ(metrics.get_total_mem_capacity(), 0);

    auto metrics_resp = FetchUrl(http_port, "/metrics");
    EXPECT_EQ(metrics_resp.http_status, 200);
    EXPECT_NE(metrics_resp.body.find("master_allocated_bytes 4096"),
              std::string::npos);
    EXPECT_NE(metrics_resp.body.find("master_total_capacity_bytes 8388608"),
              std::string::npos);
    EXPECT_EQ(metrics.get_allocated_mem_size(), kAllocationSize);
    EXPECT_EQ(metrics.get_total_mem_capacity(), segment.size);
    EXPECT_EQ(metrics.get_segment_allocated_mem_size(segment.name),
              kAllocationSize);
    EXPECT_EQ(metrics.get_segment_total_mem_capacity(segment.name),
              segment.size);

    // Losing service availability must clear the old leader projection even
    // while the delegate remains installed. A concurrent refresh is
    // serialized with this transition and cannot restore stale values.
    admin_server.SetServiceAvailable(false);
    EXPECT_EQ(metrics.get_allocated_mem_size(), 0);
    EXPECT_EQ(metrics.get_total_mem_capacity(), 0);
    {
        const std::string serialized = metrics.serialize_metrics();
        EXPECT_EQ(serialized.find("segment=\"" + segment.name + "\""),
                  std::string::npos);
    }
    EXPECT_EQ(metrics.get_segment_allocated_mem_size(segment.name), 0);
    EXPECT_EQ(metrics.get_segment_total_mem_capacity(segment.name), 0);

    metrics_resp = FetchUrl(http_port, "/metrics");
    EXPECT_EQ(metrics_resp.http_status, 200);
    EXPECT_NE(metrics_resp.body.find("master_allocated_bytes 0"),
              std::string::npos);
    EXPECT_NE(metrics_resp.body.find("master_total_capacity_bytes 0"),
              std::string::npos);
    EXPECT_EQ(metrics_resp.body.find("segment=\"" + segment.name + "\""),
              std::string::npos);
    admin_server.SetServiceAvailable(true);
    metrics_resp = FetchUrl(http_port, "/metrics");
    EXPECT_EQ(metrics_resp.http_status, 200);
    EXPECT_EQ(metrics.get_allocated_mem_size(), kAllocationSize);
    EXPECT_EQ(metrics.get_total_mem_capacity(), segment.size);

    auto segments_resp = FetchUrl(http_port, "/get_all_segments");
    EXPECT_EQ(segments_resp.http_status, 200);
    EXPECT_NE(segments_resp.body.find(segment.name), std::string::npos);

    auto query_resp =
        FetchUrl(http_port, "/query_segment?segment=" + segment.name);
    EXPECT_EQ(query_resp.http_status, 200);
    EXPECT_NE(query_resp.body.find(segment.name), std::string::npos);
    EXPECT_NE(query_resp.body.find("Capacity(bytes)"), std::string::npos);

    auto detail_resp = FetchUrl(http_port, "/get_segments_detail");
    EXPECT_EQ(detail_resp.http_status, 200);
    EXPECT_NE(detail_resp.body.find("\"total_segments\""), std::string::npos);
    EXPECT_NE(detail_resp.body.find("\"segments\""), std::string::npos);
    EXPECT_NE(detail_resp.body.find(segment.name), std::string::npos);
    EXPECT_NE(detail_resp.body.find("\"allocator_used_bytes\""),
              std::string::npos);
    EXPECT_NE(detail_resp.body.find("\"allocator_capacity_bytes\""),
              std::string::npos);

    ASSERT_TRUE(service
                    ->PutRevoke(client_id, "admin_metrics_projection_key",
                                ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service->UnmountSegment(segment.id, client_id).has_value());

    admin_server.Stop();
}

TEST_F(MasterMetricsTest, BatchRequestTest) {
    const uint64_t default_kv_lease_ttl = 100;
    auto& metrics = MasterMetricManager::instance();
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = default_kv_lease_ttl;
    WrappedMasterService service_(service_config);

    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    UUID segment_id = generate_uuid();
    Segment segment;
    segment.id = segment_id;
    segment.name = segment_name;
    segment.base = kBufferAddress;
    segment.size = kSegmentSize;
    UUID client_id = generate_uuid();

    std::vector<std::string> keys = {"test_key1", "test_key2", "test_key3"};
    std::vector<uint64_t> value_lengths = {1024, 2048, 512};
    ReplicateConfig config;
    config.replica_num = 1;

    // Mount segment
    auto mount_result = service_.MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Test BatchExistKey request (should all return false initially)
    auto batch_exist_result = service_.BatchExistKey(keys, "default");
    ASSERT_EQ(batch_exist_result.size(), 3);
    ASSERT_EQ(metrics.get_batch_exist_key_requests(), 1);
    ASSERT_EQ(metrics.get_batch_exist_key_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_failures(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_items(), 3);
    ASSERT_EQ(metrics.get_batch_exist_key_failed_items(), 0);

    // Test BatchPutStart request
    auto batch_put_start_result =
        service_.BatchPutStart(client_id, keys, value_lengths, config);
    ASSERT_EQ(batch_put_start_result.size(), 3);
    ASSERT_EQ(metrics.get_batch_put_start_requests(), 1);
    ASSERT_EQ(metrics.get_batch_put_start_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_items(), 3);
    ASSERT_EQ(metrics.get_batch_put_start_failed_items(), 0);

    // Test BatchGetReplicaList request (should all fail)
    auto batch_get_replica_result = service_.BatchGetReplicaList(keys);
    ASSERT_EQ(batch_get_replica_result.size(), 3);
    ASSERT_EQ(metrics.get_batch_get_replica_list_requests(), 1);
    ASSERT_EQ(metrics.get_batch_get_replica_list_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failures(), 1);
    ASSERT_EQ(metrics.get_batch_get_replica_list_items(), 3);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failed_items(), 3);

    // Test BatchPutEnd request
    std::vector<ObjectMeta> object_metas;
    object_metas.reserve(keys.size());
    for (const auto& key : keys) {
        object_metas.emplace_back(ObjectMeta{key, std::nullopt});
    }
    auto batch_put_end_result = service_.BatchPutEnd(client_id, object_metas);
    ASSERT_EQ(batch_put_end_result.size(), 3);
    ASSERT_EQ(metrics.get_batch_put_end_requests(), 1);
    ASSERT_EQ(metrics.get_batch_put_end_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_end_items(), 3);
    ASSERT_EQ(metrics.get_batch_put_end_failed_items(), 0);

    // Test BatchExistKey again (should all return true now)
    auto batch_exist_result2 = service_.BatchExistKey(keys, "default");
    ASSERT_EQ(batch_exist_result2.size(), 3);
    ASSERT_EQ(metrics.get_batch_exist_key_requests(), 2);
    ASSERT_EQ(metrics.get_batch_exist_key_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_failures(), 0);
    ASSERT_EQ(metrics.get_batch_exist_key_items(), 6);
    ASSERT_EQ(metrics.get_batch_exist_key_failed_items(), 0);

    // Test BatchGetReplicaList again (should all succeed now)
    auto batch_get_replica_result2 = service_.BatchGetReplicaList(keys);
    ASSERT_EQ(batch_get_replica_result2.size(), 3);
    ASSERT_EQ(metrics.get_batch_get_replica_list_requests(), 2);
    ASSERT_EQ(metrics.get_batch_get_replica_list_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failures(), 1);
    ASSERT_EQ(metrics.get_batch_get_replica_list_items(), 6);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failed_items(), 3);

    // Test BatchPutRevoke request (should all fail)
    auto batch_put_revoke_result = service_.BatchPutRevoke(client_id, keys);
    ASSERT_EQ(batch_put_revoke_result.size(), 3);
    ASSERT_EQ(metrics.get_batch_put_revoke_requests(), 1);
    ASSERT_EQ(metrics.get_batch_put_revoke_partial_successes(), 0);
    ASSERT_EQ(metrics.get_batch_put_revoke_failures(), 1);
    ASSERT_EQ(metrics.get_batch_put_revoke_items(), 3);
    ASSERT_EQ(metrics.get_batch_put_revoke_failed_items(), 3);

    // Test partial success
    keys.push_back("test_key4");
    value_lengths.push_back(512);
    auto batch_get_replica_result3 = service_.BatchGetReplicaList(keys);
    ASSERT_EQ(batch_get_replica_result3.size(), 4);
    ASSERT_EQ(metrics.get_batch_get_replica_list_requests(), 3);
    ASSERT_EQ(metrics.get_batch_get_replica_list_partial_successes(), 1);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failures(), 1);
    ASSERT_EQ(metrics.get_batch_get_replica_list_items(), 10);
    ASSERT_EQ(metrics.get_batch_get_replica_list_failed_items(), 4);

    auto batch_put_start_result2 =
        service_.BatchPutStart(client_id, keys, value_lengths, config);
    ASSERT_EQ(batch_put_start_result2.size(), 4);
    ASSERT_EQ(metrics.get_batch_put_start_requests(), 2);
    ASSERT_EQ(metrics.get_batch_put_start_partial_successes(), 1);
    ASSERT_EQ(metrics.get_batch_put_start_failures(), 0);
    ASSERT_EQ(metrics.get_batch_put_start_items(), 7);
    ASSERT_EQ(metrics.get_batch_put_start_failed_items(), 3);
}

// ---------------------------------------------------------------------------
// Tests for local SSD metrics (Bug 1 fix)
// ---------------------------------------------------------------------------

// Helper: put a key into a mem segment and immediately notify offload success,
// simulating the client-side SSD write completing.
static std::string PutKeyAndOffload(MasterService& svc, const UUID& client_id,
                                    const std::string& segment_name,
                                    uint64_t value_size,
                                    const std::string& key) {
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto put_start =
        svc.PutStart(client_id, key, TenantId::Default(), value_size, cfg);
    if (!put_start) return "";
    svc.PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY);

    StorageObjectMetadata meta;
    meta.data_size = static_cast<int64_t>(value_size);
    meta.transport_endpoint = "127.0.0.1:9999";
    std::vector<OffloadTaskItem> tasks{
        OffloadTaskItem{.tenant_id = "default",
                        .key = key,
                        .size = static_cast<int64_t>(value_size)}};
    svc.NotifyOffloadSuccess(client_id, tasks, {meta});
    return key;
}

// Verify that creating a LocalDiskReplica (via NotifyOffloadSuccess) increments
// file_allocated_size, and that removing the key decrements it back to zero.
TEST_F(MasterMetricsTest, LocalDiskReplicaAllocatedSize) {
    auto& metrics = MasterMetricManager::instance();
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    MasterService svc(config);

    constexpr size_t kBuf = 0x400000000;
    constexpr size_t kSegSize = 64 * 1024 * 1024;
    constexpr uint64_t kValueSize = 4096;

    UUID client_id = generate_uuid();
    Segment seg;
    seg.id = generate_uuid();
    seg.name = "ssd_alloc_test_segment";
    seg.base = kBuf;
    seg.size = kSegSize;
    seg.te_endpoint = seg.name;

    ASSERT_TRUE(svc.MountSegment(seg, client_id).has_value());
    ASSERT_TRUE(svc.MountLocalDiskSegment(client_id, true).has_value());

    const int64_t baseline = metrics.get_allocated_file_size();

    // After NotifyOffloadSuccess, a LocalDiskReplica is created.
    std::string key = PutKeyAndOffload(svc, client_id, seg.name, kValueSize,
                                       "ssd_alloc_test_key");
    ASSERT_FALSE(key.empty());
    EXPECT_EQ(metrics.get_allocated_file_size(), baseline + kValueSize);

    // After removing the key the LocalDiskReplica is destroyed; gauge resets.
    ASSERT_TRUE(svc.Remove(key, TenantId::Default()).has_value());
    EXPECT_EQ(metrics.get_allocated_file_size(), baseline);
}

// Verify that OffloadObjectHeartbeat updates total_file_capacity correctly,
// including when a client reports a changed capacity on a subsequent heartbeat.
TEST_F(MasterMetricsTest, LocalDiskSegmentCapacityHeartbeat) {
    auto& metrics = MasterMetricManager::instance();
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    MasterService svc(config);

    constexpr size_t kBuf = 0x500000000;
    constexpr size_t kSegSize = 64 * 1024 * 1024;
    constexpr int64_t kCap1 = 800LL * 1024 * 1024 * 1024;  // 800 GB
    constexpr int64_t kCap2 = 400LL * 1024 * 1024 * 1024;  // 400 GB

    UUID client_id = generate_uuid();
    Segment seg;
    seg.id = generate_uuid();
    seg.name = "ssd_capacity_test_segment";
    seg.base = kBuf;
    seg.size = kSegSize;
    seg.te_endpoint = seg.name;

    ASSERT_TRUE(svc.MountSegment(seg, client_id).has_value());
    ASSERT_TRUE(svc.MountLocalDiskSegment(client_id, true).has_value());

    const int64_t baseline = metrics.get_total_file_capacity();

    // ReportSsdCapacity: client reports 800 GB.
    ASSERT_TRUE(svc.ReportSsdCapacity(client_id, kCap1).has_value());
    EXPECT_EQ(metrics.get_total_file_capacity(), baseline + kCap1);

    // Client reports 400 GB (e.g. config changed).
    // Gauge must be updated to reflect the new value, not double-counted.
    ASSERT_TRUE(svc.ReportSsdCapacity(client_id, kCap2).has_value());
    EXPECT_EQ(metrics.get_total_file_capacity(), baseline + kCap2);

    // Idempotent: same capacity reported again — gauge must not change.
    ASSERT_TRUE(svc.ReportSsdCapacity(client_id, kCap2).has_value());
    EXPECT_EQ(metrics.get_total_file_capacity(), baseline + kCap2);
}

TEST_F(MasterMetricsTest, PutStartReplicaAllocationFailureMetric) {
    const uint64_t default_kv_lease_ttl = 100;
    auto& metrics = MasterMetricManager::instance();
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = default_kv_lease_ttl;
    WrappedMasterService service_(service_config);

    const int64_t allocation_failures_before =
        metrics.get_put_start_alloc_failures();
    const int64_t put_start_failures_before = metrics.get_put_start_failures();

    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_.PutStart(
        generate_uuid(), "allocation_failure_key", 1024, config);

    ASSERT_FALSE(put_start_result.has_value());
    ASSERT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_EQ(metrics.get_put_start_alloc_failures(),
              allocation_failures_before + 1);
    ASSERT_EQ(metrics.get_put_start_failures(), put_start_failures_before + 1);
}

TEST_F(MasterMetricsTest, SummaryUsesWindowRatesAndCumulativeEviction) {
    auto& metrics = MasterMetricManager::instance();

    const std::string baseline_summary =
        metrics.get_summary_string_and_update_snapshot();
    EXPECT_NE(baseline_summary.find("Requests (Success/Total per sec):"),
              std::string::npos);
    EXPECT_NE(baseline_summary.find("PutStart=0.00/0.00"), std::string::npos);

    metrics.inc_put_start_requests(4);
    metrics.inc_put_start_failures(1);
    metrics.inc_batch_put_start_requests(5);
    metrics.inc_batch_put_start_partial_success(2);
    metrics.inc_eviction_success(3, 4096);
    metrics.inc_eviction_fail();
    metrics.inc_mem_eviction_success(3, 4096);
    metrics.inc_mem_eviction_fail();
    metrics.inc_nof_eviction_success(1, 2048);
    metrics.inc_nof_eviction_fail();

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const std::string window_summary = metrics.get_summary_string();
    EXPECT_NE(window_summary.find("Requests (Success/Total per sec):"),
              std::string::npos);
    EXPECT_NE(window_summary.find("PutStart="), std::string::npos);
    EXPECT_EQ(window_summary.find("/s"), std::string::npos);
    EXPECT_EQ(window_summary.find("PutStart=3/4"), std::string::npos);
    EXPECT_NE(window_summary.find("Batch Requests (per sec"),
              std::string::npos);
    EXPECT_NE(
        window_summary.find("Eviction: Success/Attempts=1/2, AllocFail=0, "
                            "PartialAlloc=0, keys=3, size=4.00 KB"),
        std::string::npos);
    EXPECT_NE(window_summary.find("Mem Eviction: Success/Attempts=1/2, "
                                  "keys=3, size=4.00 KB"),
              std::string::npos);
    EXPECT_NE(window_summary.find("NoF Eviction: Success/Attempts=1/2, "
                                  "keys=1, size=2.00 KB"),
              std::string::npos);

    const std::string reported_summary =
        metrics.get_summary_string_and_update_snapshot();
    EXPECT_NE(
        reported_summary.find("Eviction: Success/Attempts=1/2, AllocFail=0, "
                              "PartialAlloc=0, keys=3, size=4.00 KB"),
        std::string::npos);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const std::string idle_summary =
        metrics.get_summary_string_and_update_snapshot();
    EXPECT_NE(idle_summary.find("PutStart=0.00/0.00"), std::string::npos);
    EXPECT_NE(idle_summary.find("Eviction: Success/Attempts=1/2, "
                                "AllocFail=0, PartialAlloc=0, keys=3, "
                                "size=4.00 KB"),
              std::string::npos);
    EXPECT_NE(idle_summary.find("Mem Eviction: Success/Attempts=1/2, "
                                "keys=3, size=4.00 KB"),
              std::string::npos);
    EXPECT_NE(idle_summary.find("NoF Eviction: Success/Attempts=1/2, "
                                "keys=1, size=2.00 KB"),
              std::string::npos);
}

// Verify that the SSD Offload path (LOCAL_DISK replicas) is tracked
// consistently by both cache-total accounting and hit counters.
TEST_F(MasterMetricsTest, SsdOffloadCacheHitAndTotalConsistent) {
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;

    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 100;
    service_config.enable_offload = true;
    service_config.enable_metric_reporting = true;
    WrappedMasterService service_(service_config);
    ASSERT_EQ(ErrorCode::OK, service_.Start());

    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;
    std::string segment_name = "test_segment";
    UUID segment_id = generate_uuid();
    Segment segment;
    segment.id = segment_id;
    segment.name = segment_name;
    segment.base = kBufferAddress;
    segment.size = kSegmentSize;
    UUID client_id = generate_uuid();

    std::string key = "ssd_offload_key";
    uint64_t value_length = 2048;
    ReplicateConfig config;
    config.replica_num = 1;

    // Record baselines (singleton counters are not reset between tests).
    const auto base_stats = metrics.calculate_cache_stats();
    const int64_t base_mem_hit_nums =
        static_cast<int64_t>(base_stats.at(CacheHitStat::MEMORY_HITS));
    const int64_t base_ssd_hit_nums =
        static_cast<int64_t>(base_stats.at(CacheHitStat::SSD_HITS));
    const int64_t base_mem_total =
        static_cast<int64_t>(base_stats.at(CacheHitStat::MEMORY_TOTAL));
    const int64_t base_ssd_total =
        static_cast<int64_t>(base_stats.at(CacheHitStat::SSD_TOTAL));
    const int64_t base_mem_hit_bytes = metrics.get_mem_cache_hit_bytes();
    const int64_t base_file_hit_bytes = metrics.get_file_cache_hit_bytes();
    const int64_t base_mem_cache_nums = metrics.get_mem_cache_nums();
    const int64_t base_file_cache_nums = metrics.get_file_cache_nums();

    // Step 1: Mount segment and create a completed MEMORY replica.
    auto mount_result = service_.MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());
    auto put_start_result =
        service_.PutStart(client_id, key, value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_.PutEnd(
        client_id, ObjectMeta{key, std::nullopt}, ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // After PutEnd: MEMORY_TOTAL should increment by 1.
    auto stats = metrics.calculate_cache_stats();
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::MEMORY_TOTAL)),
              base_mem_total + 1);
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::SSD_TOTAL)),
              base_ssd_total);
    ASSERT_EQ(metrics.get_mem_cache_nums(), base_mem_cache_nums + 1);
    ASSERT_EQ(metrics.get_file_cache_nums(), base_file_cache_nums);

    // Step 2: Mount local disk segment and add LOCAL_DISK replica via
    // NotifyOffloadSuccess.
    auto mount_disk_result = service_.MountLocalDiskSegment(
        client_id, /*enable_offloading=*/true, "tcp://127.0.0.1:9999");
    ASSERT_TRUE(mount_disk_result.has_value());

    OffloadTaskItem task{.tenant_id = "default",
                         .key = key,
                         .size = static_cast<int64_t>(value_length)};
    StorageObjectMetadata obj_meta{
        .bucket_id = 0,
        .offset = 0,
        .key_size = 0,
        .data_size = static_cast<int64_t>(value_length),
        .transport_endpoint = "tcp://127.0.0.1:9999"};
    auto offload_result =
        service_.NotifyOffloadSuccess(client_id, {task}, {obj_meta});
    ASSERT_TRUE(offload_result.has_value());

    // After offload: SSD_TOTAL should increment by 1, MEMORY_TOTAL unchanged.
    stats = metrics.calculate_cache_stats();
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::MEMORY_TOTAL)),
              base_mem_total + 1);
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::SSD_TOTAL)),
              base_ssd_total + 1);
    ASSERT_EQ(metrics.get_mem_cache_nums(), base_mem_cache_nums + 1);
    ASSERT_EQ(metrics.get_file_cache_nums(), base_file_cache_nums + 1);

    // Step 3: Remove the object (removes both MEMORY and LOCAL_DISK replicas).
    // Wait for lease expiry so Remove succeeds.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    auto evict_result = service_.Remove(key, "default");
    ASSERT_TRUE(evict_result.has_value());

    // After Remove: both totals should return to baseline.
    stats = metrics.calculate_cache_stats();
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::MEMORY_TOTAL)),
              base_mem_total);
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::SSD_TOTAL)),
              base_ssd_total);
    ASSERT_EQ(metrics.get_mem_cache_nums(), base_mem_cache_nums);
    ASSERT_EQ(metrics.get_file_cache_nums(), base_file_cache_nums);

    // Step 4: Test SSD hit path by creating an object with only a LOCAL_DISK
    // replica. Use NotifyOffloadSuccess with a key that has no existing
    // metadata — AddReplica will create the metadata and add LOCAL_DISK.
    std::string ssd_only_key = "ssd_only_key";
    OffloadTaskItem task2{.tenant_id = "default",
                          .key = ssd_only_key,
                          .size = static_cast<int64_t>(value_length)};
    StorageObjectMetadata obj_meta2{
        .bucket_id = 0,
        .offset = 0,
        .key_size = 0,
        .data_size = static_cast<int64_t>(value_length),
        .transport_endpoint = "tcp://127.0.0.1:9998"};
    auto offload_result2 =
        service_.NotifyOffloadSuccess(client_id, {task2}, {obj_meta2});
    ASSERT_TRUE(offload_result2.has_value());

    // Verify SSD_TOTAL incremented for the new key.
    stats = metrics.calculate_cache_stats();
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::SSD_TOTAL)),
              base_ssd_total + 1);

    // GetReplicaList should hit LOCAL_DISK, incrementing SSD hit counters.
    auto get_result = service_.GetReplicaList(ssd_only_key, "default");
    ASSERT_TRUE(get_result.has_value());

    stats = metrics.calculate_cache_stats();
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::MEMORY_HITS)),
              base_mem_hit_nums);
    ASSERT_EQ(static_cast<int64_t>(stats.at(CacheHitStat::SSD_HITS)),
              base_ssd_hit_nums + 1);
    ASSERT_EQ(metrics.get_mem_cache_hit_bytes(), base_mem_hit_bytes);
    ASSERT_EQ(metrics.get_file_cache_hit_bytes(),
              base_file_hit_bytes + value_length);

    // Clean up.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    service_.Remove(ssd_only_key, "default");
}

// Build info is an "info"-style metric: the value is always 1 and the version
// strings are carried by labels, so serialization must emit a single series
// containing both version labels.
TEST_F(MasterMetricsTest, BuildInfoMetricIsSerialized) {
    auto& metrics = MasterMetricManager::instance();

    const std::string serialized = metrics.serialize_metrics();

    ASSERT_NE(serialized.find("mooncake_build_info"), std::string::npos)
        << "build info metric missing from serialized output";
    // Label order inside the series is not asserted: only the presence of both
    // labels with the compiled-in values matters for scraping and grouping.
    EXPECT_NE(serialized.find("version=\"" + GetMooncakeStoreVersion() + "\""),
              std::string::npos)
        << "RPC handshake version missing from build info labels";
    EXPECT_NE(serialized.find("display_version=\"" +
                              std::string(MOONCAKE_DISPLAY_VERSION) + "\""),
              std::string::npos)
        << "display version missing from build info labels";

    // The series value is fixed at 1; extract the number after the closing
    // brace of the build info series to confirm it is exposed as such.
    const auto metric_pos = serialized.find("mooncake_build_info{");
    ASSERT_NE(metric_pos, std::string::npos)
        << "build info metric has no labelled series";
    const auto brace_end = serialized.find('}', metric_pos);
    ASSERT_NE(brace_end, std::string::npos);
    const auto line_end = serialized.find('\n', brace_end);
    const std::string value_part =
        serialized.substr(brace_end + 1, line_end == std::string::npos
                                             ? std::string::npos
                                             : line_end - brace_end - 1);
    EXPECT_NE(value_part.find('1'), std::string::npos)
        << "build info value should be 1, got:" << value_part;
}

// Verify the five SSD offload lifecycle counters increment per client_id
// label. MasterMetricManager is a process-wide singleton without reset APIs,
// so the test uses unique client_id labels whose values are determined solely
// by this test, independent of cumulative singleton state from other tests.
TEST_F(MasterMetricsTest, OffloadCountersIncrementByClient) {
    auto& mm = MasterMetricManager::instance();
    const std::string cid_a = "offload-metric-test-a";
    const std::string cid_b = "offload-metric-test-b";

    mm.inc_offload_enqueued(cid_a, 10);
    mm.inc_offload_enqueued(cid_b, 5);
    mm.inc_offload_completed(cid_a, 7);
    mm.inc_offload_failed(cid_a, 2);
    mm.inc_offload_cancelled(cid_a, 1);
    mm.inc_offload_enqueue_rejected(cid_b, 3);

    const std::string out = mm.serialize_metrics();
    EXPECT_NE(out.find("master_offload_enqueued_total{client_id=\"offload-"
                       "metric-test-a\"} 10"),
              std::string::npos);
    EXPECT_NE(out.find("master_offload_enqueued_total{client_id=\"offload-"
                       "metric-test-b\"} 5"),
              std::string::npos);
    EXPECT_NE(out.find("master_offload_completed_total{client_id=\"offload-"
                       "metric-test-a\"} 7"),
              std::string::npos);
    EXPECT_NE(out.find("master_offload_failed_total{client_id=\"offload-metric-"
                       "test-a\"} 2"),
              std::string::npos);
    EXPECT_NE(out.find("master_offload_cancelled_total{client_id=\"offload-"
                       "metric-test-a\"} 1"),
              std::string::npos);
    EXPECT_NE(out.find("master_offload_enqueue_rejected_total{client_id="
                       "\"offload-metric-test-b\"} 3"),
              std::string::npos);
}

TEST_F(MasterMetricsTest, OffloadQueueBacklogMetricsLifecycle) {
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 10;
    service_config.enable_offload = true;
    service_config.offload_on_evict = false;
    service_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(service_config);

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "offload_backlog_segment";
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    ASSERT_TRUE(service
                    ->MountLocalDiskSegment(client_id,
                                            /*enable_offloading=*/true,
                                            "tcp://127.0.0.1:19999")
                    .has_value());

    const int http_port = getFreeTcpPort();
    MasterAdminServer admin_server(static_cast<uint16_t>(http_port),
                                   /*enable_metric_reporting=*/false);
    ASSERT_TRUE(admin_server.Start());
    admin_server.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin_server.SetServiceDelegate(service);
    admin_server.SetServiceAvailable(true);

    auto& metrics = MasterMetricManager::instance();
    ReplicateConfig config;
    config.replica_num = 1;

    // 1. Enqueue two objects via write-through PutEnd.
    constexpr uint64_t kSize1 = 2048;
    constexpr uint64_t kSize2 = 4096;
    ASSERT_TRUE(
        service->PutStart(client_id, "backlog_k1", kSize1, config).has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{"backlog_k1", std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_TRUE(
        service->PutStart(client_id, "backlog_k2", kSize2, config).has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{"backlog_k2", std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());

    auto resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_objects 2\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_bytes 6144\n"),
              std::string::npos);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 2);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize1 + kSize2));
    EXPECT_GE(metrics.get_offload_queue_oldest_pending_age_ms(), 10);

    auto summary_resp = FetchUrl(http_port, "/metrics/summary");
    ASSERT_EQ(summary_resp.http_status, 200);
    EXPECT_NE(summary_resp.body.find(
                  "OffloadQueue: queued_objects=2, queued_bytes=6.00 KB"),
              std::string::npos);

    // 2. Cancel the first queued offload by removing its key.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_TRUE(service->Remove("backlog_k1", "default").has_value());
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_objects 1\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_bytes 4096\n"),
              std::string::npos);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 1);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize2));

    // 3. Heartbeat drain moves pending tasks out and returns gauges to zero.
    auto drained =
        service->OffloadObjectHeartbeat(client_id, /*enable_offloading=*/true);
    ASSERT_TRUE(drained.has_value());
    ASSERT_EQ(drained->size(), 1u);
    EXPECT_EQ((*drained)[0].key, "backlog_k2");

    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_objects 0\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_bytes 0\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_oldest_pending_age_ms 0\n"),
              std::string::npos);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);

    // 4. Repeated completion reports stay idempotent and never underflow.
    OffloadTaskItem completed_task{.tenant_id = "default",
                                   .key = "backlog_k2",
                                   .size = static_cast<int64_t>(kSize2),
                                   .token = std::nullopt,
                                   .managed_weight = false};
    StorageObjectMetadata obj_meta{
        .bucket_id = 0,
        .offset = 0,
        .key_size = 0,
        .data_size = static_cast<int64_t>(kSize2),
        .transport_endpoint = "tcp://127.0.0.1:19999"};
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(client_id, {completed_task}, {obj_meta})
            .has_value());
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(client_id, {completed_task}, {obj_meta})
            .has_value());
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);

    // 5. Losing service availability clears projected backlog gauges, and
    // client unmount clears pending entries cleanly to zero.
    constexpr uint64_t kSize3 = 1024;
    ASSERT_TRUE(
        service->PutStart(client_id, "backlog_k3", kSize3, config).has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{"backlog_k3", std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 1);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize3));

    admin_server.SetServiceAvailable(false);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);

    admin_server.SetServiceAvailable(true);
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 1);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize3));

    // Clearing the service delegate also resets projected backlog gauges.
    admin_server.SetServiceDelegate(nullptr);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);
    admin_server.SetServiceDelegate(service);
    admin_server.SetServiceAvailable(true);
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 1);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize3));

    ASSERT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_objects 0\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_queued_bytes 0\n"),
              std::string::npos);
    EXPECT_NE(resp.body.find("master_offload_queue_oldest_pending_age_ms 0\n"),
              std::string::npos);
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);

    // Stopping MasterAdminServer while a nonzero backlog is projected must
    // clear singleton gauges so subsequent direct serializations do not leak
    // stale backlog from a destroyed service.
    ASSERT_TRUE(service
                    ->MountLocalDiskSegment(client_id,
                                            /*enable_offloading=*/true,
                                            "tcp://127.0.0.1:19999")
                    .has_value());
    ASSERT_TRUE(
        service->PutStart(client_id, "backlog_k4", kSize3, config).has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{"backlog_k4", std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());
    resp = FetchUrl(http_port, "/metrics");
    ASSERT_EQ(resp.http_status, 200);
    ASSERT_EQ(metrics.get_offload_queue_queued_objects(), 1);
    ASSERT_EQ(metrics.get_offload_queue_queued_bytes(),
              static_cast<int64_t>(kSize3));

    admin_server.Stop();
    EXPECT_EQ(metrics.get_offload_queue_queued_objects(), 0);
    EXPECT_EQ(metrics.get_offload_queue_queued_bytes(), 0);
    EXPECT_EQ(metrics.get_offload_queue_oldest_pending_age_ms(), 0);
    const std::string after_stop = metrics.serialize_metrics();
    EXPECT_NE(after_stop.find("master_offload_queue_queued_objects 0\n"),
              std::string::npos);
    EXPECT_NE(after_stop.find("master_offload_queue_queued_bytes 0\n"),
              std::string::npos);
    EXPECT_NE(after_stop.find("master_offload_queue_oldest_pending_age_ms 0\n"),
              std::string::npos);
}

// Capture only the removed diagnostics; generic verbose RPC tracing remains.
class DuplicatePutLogSink : public google::LogSink {
   public:
    DuplicatePutLogSink() : old_verbosity_(FLAGS_v) {
        google::AddLogSink(this);
    }
    ~DuplicatePutLogSink() override {
        google::RemoveLogSink(this);
        FLAGS_v = old_verbosity_;
    }
    void send(google::LogSeverity, const char*, const char*, int,
              const struct ::tm*, const char* message,
              size_t message_len) override {
        const std::string text(message, message_len);
        if (text.find("info=object_already_exists") != std::string::npos ||
            (text.find("BatchPutStart failed for key[") != std::string::npos &&
             text.find("OBJECT_ALREADY_EXISTS") != std::string::npos)) {
            duplicate_logs.fetch_add(1);
        }
        if (text.find("BatchPutStart: keys.size()=") != std::string::npos) {
            other_errors.fetch_add(1);
        }
    }
    std::atomic<int> duplicate_logs{0};
    std::atomic<int> other_errors{0};

   private:
    int old_verbosity_;
};

TEST_F(MasterMetricsTest, DuplicatePutResponsesCountItemsWithoutPerKeyLogs) {
    auto& metrics = MasterMetricManager::instance();
    DuplicatePutLogSink sink;
    // Cover both verbosity levels and both batch placement paths.
    for (int verbosity : {0, 1}) {
        FLAGS_v = verbosity;
        for (bool same_node : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "v=" << verbosity << ", same_node=" << same_node);
            WrappedMasterServiceConfig service_config;
            service_config.default_kv_lease_ttl = 100;
            service_config.enable_metric_reporting = false;
            WrappedMasterService service(service_config);
            const auto client_id = generate_uuid();
            Segment segment;
            segment.id = generate_uuid();
            segment.name = "duplicate_metric_segment";
            segment.base = 0x300000000;
            segment.size = 16 * 1024 * 1024;
            ASSERT_TRUE(service.MountSegment(segment, client_id));
            ReplicateConfig config;
            config.replica_num = 1;
            config.prefer_alloc_in_same_node = same_node;
            const auto single_baseline =
                metrics.get_put_start_object_already_exists();
            const auto batch_baseline =
                metrics.get_batch_put_start_object_already_exists();
            auto expect_duplicates = [&](int64_t single, int64_t batch) {
                EXPECT_EQ(metrics.get_put_start_object_already_exists(),
                          single_baseline + single);
                EXPECT_EQ(metrics.get_batch_put_start_object_already_exists(),
                          batch_baseline + batch);
            };
            const auto single_failures = metrics.get_put_start_failures();
            const auto batch_failures = metrics.get_batch_put_start_failures();
            const auto partial =
                metrics.get_batch_put_start_partial_successes();

            ASSERT_TRUE(service.PutStart(client_id, "existing", 1024, config));
            ASSERT_TRUE(service.PutEnd(client_id,
                                       ObjectMeta{"existing", std::nullopt},
                                       ReplicaType::MEMORY));
            expect_duplicates(0, 0);
            auto duplicate =
                service.PutStart(client_id, "existing", 1024, config);
            ASSERT_FALSE(duplicate);
            EXPECT_EQ(duplicate.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
            expect_duplicates(1, 0);
            EXPECT_EQ(metrics.get_put_start_failures(), single_failures + 1);

            auto all = service.BatchPutStart(
                client_id, {"existing", "existing"}, {1024, 1024}, config);
            ASSERT_EQ(all.size(), 2);
            for (const auto& result : all) {
                ASSERT_FALSE(result);
                EXPECT_EQ(result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            expect_duplicates(1, 2);
            EXPECT_EQ(metrics.get_batch_put_start_failures(),
                      batch_failures + 1);

            auto mixed = service.BatchPutStart(client_id, {"existing", "new"},
                                               {1024, 1024}, config);
            ASSERT_EQ(mixed.size(), 2);
            ASSERT_FALSE(mixed[0]);
            EXPECT_EQ(mixed[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
            EXPECT_TRUE(mixed[1]);
            expect_duplicates(1, 3);
            EXPECT_EQ(metrics.get_batch_put_start_partial_successes(),
                      partial + 1);

            // Also count an unfinished duplicate and another attempt at the
            // key.
            auto processing = service.PutStart(client_id, "new", 1024, config);
            ASSERT_FALSE(processing);
            EXPECT_EQ(processing.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
            expect_duplicates(2, 3);
            auto invalid =
                service.BatchPutStart(client_id, {"existing"}, {}, config);
            ASSERT_EQ(invalid.size(), 1);
            ASSERT_FALSE(invalid[0]);
            EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
            EXPECT_TRUE(
                service.BatchPutStart(client_id, {}, {}, config).empty());
            expect_duplicates(2, 3);
        }
    }
    EXPECT_EQ(sink.duplicate_logs.load(), 0);
    EXPECT_EQ(sink.other_errors.load(), 4);

    const std::string sample =
        "master_put_start_object_already_exists_total " +
        std::to_string(metrics.get_put_start_object_already_exists()) + "\n";
    const std::string batch_sample =
        "master_batch_put_start_object_already_exists_total " +
        std::to_string(metrics.get_batch_put_start_object_already_exists()) +
        "\n";
    const auto serialized = metrics.serialize_metrics();
    EXPECT_NE(serialized.find(batch_sample), std::string::npos);
    EXPECT_NE(serialized.find(
                  "# TYPE master_batch_put_start_object_already_exists_total "
                  "counter"),
              std::string::npos);
    EXPECT_NE(serialized.find(sample), std::string::npos);
    EXPECT_NE(
        serialized.find(
            "# TYPE master_put_start_object_already_exists_total counter"),
        std::string::npos);
    const int port = getFreeTcpPort();
    MasterAdminServer admin_server(static_cast<uint16_t>(port),
                                   /*enable_metric_reporting=*/false);
    ASSERT_TRUE(admin_server.Start());
    const auto response = FetchUrl(port, "/metrics");
    EXPECT_EQ(response.http_status, 200);
    EXPECT_NE(response.body.find(sample), std::string::npos);
    EXPECT_NE(response.body.find(batch_sample), std::string::npos);
}

TEST_F(MasterMetricsTest, KeyGroupMetrics) {
    auto& metrics = MasterMetricManager::instance();
    metrics.configure_key_groups("state:suffix:_state,kv:suffix:_k");
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 100;
    WrappedMasterService service_(service_config);

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "key_group_segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service_.MountSegment(segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    for (const auto& [key, length] :
         std::vector<std::pair<std::string, uint64_t>>{
             {"a_k", 1024}, {"b_k", 1024}, {"a_state", 4096}, {"c", 512}}) {
        ASSERT_TRUE(
            service_.PutStart(client_id, key, length, config).has_value());
        ASSERT_TRUE(service_
                        .PutEnd(client_id, ObjectMeta{key, std::nullopt},
                                ReplicaType::MEMORY)
                        .has_value());
    }

    std::string serialized = metrics.serialize_metrics();
    EXPECT_NE(serialized.find("master_key_count_by_group{group=\"kv\"} 2"),
              std::string::npos);
    EXPECT_NE(
        serialized.find("master_value_bytes_by_group{group=\"state\"} 4096"),
        std::string::npos);
    EXPECT_NE(
        serialized.find("master_value_bytes_by_group{group=\"other\"} 512"),
        std::string::npos);

    ASSERT_EQ(4, service_.RemoveAll());
    serialized = metrics.serialize_metrics();
    EXPECT_NE(serialized.find("master_value_bytes_by_group{group=\"kv\"} 0"),
              std::string::npos);

    metrics.configure_key_groups("");
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
