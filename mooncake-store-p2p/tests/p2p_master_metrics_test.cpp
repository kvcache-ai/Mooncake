// Tests for P2PMasterMetricManager: singleton behavior, serialization and
// reset.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <string>

#include "ha/p2p_status_http_server.h"
#include "master/p2p_master_metric_manager.h"
#include "client/heartbeat_type.h"
#include "version.h"

namespace mooncake::test {

class P2PMasterMetricsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("P2PMasterMetricsTest");
        FLAGS_logtostderr = true;
        P2PMasterMetricManager::Instance().ResetAllMetrics();
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST_F(P2PMasterMetricsTest,
       StatusHttpServerInitializesComponentInfoWithoutMasterService) {
    P2PStatusHttpServer server(/*port=*/0);
    server.Start();

    const auto text = P2PMasterMetricManager::Instance().SerializeMetrics();
    EXPECT_NE(
        text.find("mooncake_component_info{component_name=\"p2p_master\""),
        std::string::npos);
    EXPECT_NE(
        text.find("component_version=\"" + GetMooncakeStoreVersion() + "\""),
        std::string::npos);
    EXPECT_NE(text.find("architecture=\"p2p\""), std::string::npos);

    server.Stop();
}

TEST_F(P2PMasterMetricsTest, CountersAndResetTest) {
    auto& metrics = P2PMasterMetricManager::Instance();
    EXPECT_EQ(&metrics, &P2PMasterMetricManager::Instance());

    metrics.IncGetReadRouteRequests();
    metrics.IncGetReadRouteByRegexRequests();
    metrics.IncBatchGetReadRouteRequests(3);
    metrics.IncGetWriteRouteRequests();
    metrics.IncPublishRouteRequests(2);
    metrics.IncBatchWithdrawRouteRequests(5);
    metrics.IncBatchGetWriteRouteRequests(7);
    metrics.IncBatchGetWriteRoutePartialSuccess(2);
    EXPECT_EQ(metrics.GetGetReadRouteRequests(), 1);
    EXPECT_EQ(metrics.GetGetReadRouteByRegexRequests(), 1);
    EXPECT_EQ(metrics.GetBatchGetReadRouteRequests(), 1);
    EXPECT_EQ(metrics.GetBatchGetReadRouteItems(), 3);
    EXPECT_EQ(metrics.GetGetWriteRouteRequests(), 1);
    EXPECT_EQ(metrics.GetPublishRouteRequests(), 2);
    EXPECT_EQ(metrics.GetBatchWithdrawRouteRequests(), 1);
    EXPECT_EQ(metrics.GetBatchWithdrawRouteItems(), 5);
    EXPECT_EQ(metrics.GetBatchGetWriteRouteRequests(), 1);
    EXPECT_EQ(metrics.GetBatchGetWriteRouteItems(), 7);
    EXPECT_EQ(metrics.GetBatchGetWriteRoutePartialSuccesses(), 1);
    EXPECT_EQ(metrics.GetBatchGetWriteRouteFailedItems(), 2);

    metrics.ResetAllMetrics();
    EXPECT_EQ(metrics.GetGetReadRouteRequests(), 0);
    EXPECT_EQ(metrics.GetGetReadRouteByRegexRequests(), 0);
    EXPECT_EQ(metrics.GetBatchGetReadRouteItems(), 0);
    EXPECT_EQ(metrics.GetGetWriteRouteRequests(), 0);
    EXPECT_EQ(metrics.GetPublishRouteRequests(), 0);
    EXPECT_EQ(metrics.GetBatchWithdrawRouteRequests(), 0);
    EXPECT_EQ(metrics.GetBatchWithdrawRouteItems(), 0);
    EXPECT_EQ(metrics.GetBatchGetWriteRouteItems(), 0);
    EXPECT_EQ(metrics.GetBatchGetWriteRouteFailedItems(), 0);
    // Shared metrics must still be reachable through the same instance.
    EXPECT_EQ(metrics.GetKeyCount(), 0);
}

TEST_F(P2PMasterMetricsTest, ComponentInfoMetricTest) {
    auto& metrics = P2PMasterMetricManager::Instance();
    metrics.SetComponentInfo("p2p_master", GetMooncakeStoreVersion(), "p2p");
    const auto text = metrics.SerializeMetrics();

    EXPECT_NE(
        text.find("mooncake_component_info{component_name=\"p2p_master\""),
        std::string::npos);
    EXPECT_NE(
        text.find("component_version=\"" + GetMooncakeStoreVersion() + "\""),
        std::string::npos);
    EXPECT_NE(text.find("architecture=\"p2p\""), std::string::npos);
}

TEST_F(P2PMasterMetricsTest, SerializeMetricsContentTest) {
    // After reset, zeros are force-marked changed so all owned metrics
    // appear.
    std::string text = P2PMasterMetricManager::Instance().SerializeMetrics();

    EXPECT_NE(text.find("master_total_capacity_bytes"), std::string::npos);
    EXPECT_NE(text.find("master_key_count"), std::string::npos);
    EXPECT_NE(text.find("master_active_clients"), std::string::npos);
    EXPECT_NE(text.find("master_heartbeat_requests_total"), std::string::npos);
    EXPECT_NE(text.find("master_allocated_bytes"), std::string::npos);
    EXPECT_NE(text.find("# HELP master_allocated_file_size_bytes "
                        "Last reported usage in bytes across mounted SSD "
                        "(NVMe) segments"),
              std::string::npos);
    EXPECT_NE(text.find("# HELP master_total_file_capacity_bytes "
                        "Total capacity in bytes of mounted SSD (NVMe) "
                        "segments"),
              std::string::npos);

    EXPECT_NE(text.find("master_get_read_route_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_get_read_route_by_regex_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_batch_get_read_route_requests_total"),
              std::string::npos);
    EXPECT_EQ(text.find("master_get_replica_list_requests_total"),
              std::string::npos);
    EXPECT_EQ(text.find("master_get_replica_list_by_regex_requests_total"),
              std::string::npos);
    EXPECT_EQ(text.find("master_batch_get_replica_list_requests_total"),
              std::string::npos);

    EXPECT_NE(text.find("master_get_write_route_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_add_replica_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_remove_replica_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_batch_remove_replica_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_batch_get_write_route_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_batch_get_write_route_items_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_batch_get_write_route_failed_items_total"),
              std::string::npos);

    EXPECT_NE(text.find("master_remove_requests_total"), std::string::npos);
    EXPECT_NE(text.find("master_remove_by_regex_requests_total"),
              std::string::npos);
    EXPECT_NE(text.find("master_remove_all_requests_total"), std::string::npos);
    EXPECT_NE(text.find("master_batch_query_ip_requests_total"),
              std::string::npos);

    EXPECT_EQ(text.find("master_put_start_requests_total"), std::string::npos);
    EXPECT_EQ(text.find("master_attempted_evictions_total"), std::string::npos);
    EXPECT_EQ(text.find("master_copy_start_requests_total"), std::string::npos);
    EXPECT_EQ(text.find("master_batch_put_start_requests_total"),
              std::string::npos);
    EXPECT_EQ(text.find("master_batch_replica_clear_requests_total"),
              std::string::npos);
}

TEST_F(P2PMasterMetricsTest, SummaryArchTagTest) {
    std::string summary = P2PMasterMetricManager::Instance().GetSummaryString();
    EXPECT_EQ(summary.find("[Arch: P2P] "), 0u);
    EXPECT_NE(summary.find("GetReadRoute="), std::string::npos);
    EXPECT_NE(summary.find("GetReadRoute:(Req="), std::string::npos);
    EXPECT_NE(summary.find("GetWriteRoute="), std::string::npos);
    EXPECT_NE(summary.find("PublishRoute="), std::string::npos);
    EXPECT_NE(summary.find("WithdrawRoute="), std::string::npos);
    EXPECT_NE(summary.find("GetWriteRoute:(Req="), std::string::npos);
    EXPECT_NE(summary.find("WithdrawRoute:(Req="), std::string::npos);
}

TEST_F(P2PMasterMetricsTest, ResetClearsClusterMetrics) {
    auto& metrics = P2PMasterMetricManager::Instance();

    ClientMetricSnapshot first;
    first.total_request.get_requests = 4;
    metrics.UpdateClientMetrics({1, 1}, first);  // adds 4
    ClientMetricSnapshot second;
    second.total_request.get_requests = 9;
    metrics.UpdateClientMetrics({1, 1}, second);  // total 9
    EXPECT_NE(P2PMasterMetricManager::Instance().SerializeMetrics().find(
                  "master_cluster_total_get_requests 9\n"),
              std::string::npos);

    metrics.ResetAllMetrics();
    const std::string text =
        P2PMasterMetricManager::Instance().SerializeMetrics();
    EXPECT_NE(text.find("master_cluster_total_get_requests 0\n"),
              std::string::npos);

    // Reset must also drop the per-client baselines: the same snapshot is
    // added in full again (fresh join), not applied as a zero delta.
    metrics.UpdateClientMetrics({1, 1}, second);
    EXPECT_NE(P2PMasterMetricManager::Instance().SerializeMetrics().find(
                  "master_cluster_total_get_requests 9\n"),
              std::string::npos);
}

}  // namespace mooncake::test
