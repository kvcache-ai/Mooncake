#include <glog/logging.h>
#include <gtest/gtest.h>

// csignal must precede coro_http_client.hpp: the bundled ylt's coro_io.hpp
// calls std::signal without including <csignal> itself.
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <ylt/coro_http/coro_http_client.hpp>

#include "client_metric.h"
#include "common/network.h"
#include "environment_variables.h"
#include "real_client.h"
#include "test_server_helpers.h"
#include "version.h"

namespace mooncake::test {
namespace {

struct HttpResponse {
    int status;
    std::string body;
};

HttpResponse FetchUrl(const std::string& url) {
    coro_http::coro_http_client client;
    auto res = client.get(url);
    return HttpResponse{res.status, std::string(res.resp_body)};
}

int GetTestPort(std::unordered_set<int>& used_ports) {
    for (int i = 0; i < 100; ++i) {
        int port = getFreeTcpPort();
        if (port > 0 && port < 65535 && !used_ports.contains(port)) {
            used_ports.insert(port);
            return port;
        }
    }
    return -1;
}

size_t CountOccurrences(const std::string& text, const std::string& needle) {
    if (needle.empty()) return 0;

    size_t count = 0;
    size_t position = 0;
    while ((position = text.find(needle, position)) != std::string::npos) {
        ++count;
        position += needle.size();
    }
    return count;
}

class ScopedEnv {
   public:
    explicit ScopedEnv(const char* name) : name_(name) {
        const char* value = std::getenv(name);
        if (value) old_value_ = value;
    }

    ~ScopedEnv() {
        if (old_value_) {
            setenv(name_, old_value_->c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

   private:
    const char* name_;
    std::optional<std::string> old_value_;
};

tl::expected<void, ErrorCode> SetupClientWithHttp(
    const std::shared_ptr<RealClient>& client, const std::string& client_addr,
    const std::string& master_addr, bool enable_http, int http_port,
    size_t global_segment_size = 0) {
    return client->setup_internal(
        client_addr, "P2PHANDSHAKE", global_segment_size,
        /*local_buffer_size=*/0, "tcp", "", master_addr, nullptr, "",
        /*local_rpc_port=*/50052, /*enable_ssd_offload=*/false,
        /*start_offload_rpc_server=*/false, /*ssd_offload_path=*/"",
        /*tenant_id=*/"default", enable_http, http_port);
}

}  // namespace

class ClientMetricsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("ClientMetricsTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST_F(ClientMetricsTest, TransferMetricsSummaryTest) {
    TransferMetric metrics;

    // Test empty metrics
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("Total Read: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("Get: No data") != std::string::npos);
    EXPECT_TRUE(summary.find("Put: No data") != std::string::npos);

    // Add some data
    metrics.total_read_bytes.inc(1024);              // 1KB
    metrics.total_write_bytes.inc(2 * 1024 * 1024);  // 2MB

    // Add latency observations
    metrics.get_latency_us.observe(150);  // 150 microseconds
    metrics.get_latency_us.observe(200);  // 200 microseconds
    metrics.get_latency_us.observe(300);  // 300 microseconds

    metrics.put_latency_us.observe(500);  // 500 microseconds
    metrics.put_latency_us.observe(750);  // 750 microseconds

    summary = metrics.summary_metrics();

    // Check byte formatting
    EXPECT_TRUE(summary.find("Total Read: 1.00 KB") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 2.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("Average Read Throughput:") != std::string::npos);
    EXPECT_TRUE(summary.find("Average Write Throughput:") != std::string::npos);

    // Check latency summaries
    EXPECT_TRUE(summary.find("Get: count=3") != std::string::npos);
    EXPECT_TRUE(summary.find("Put: count=2") != std::string::npos);

    // Check percentiles are present
    EXPECT_TRUE(summary.find("p95<") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos);

    std::cout << "Transfer Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, MasterClientMetricsSummaryTest) {
    MasterClientMetric metrics;

    // Test empty metrics
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("No RPC calls recorded") != std::string::npos);

    // Add some RPC calls
    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    std::array<std::string, 1> mount_segment_label = {"MountSegment"};
    std::array<std::string, 1> unmount_segment_label = {"UnmountSegment"};

    // Simulate RPC calls
    metrics.rpc_count.inc(get_replica_label);
    metrics.rpc_count.inc(get_replica_label);
    metrics.rpc_count.inc(mount_segment_label);
    metrics.rpc_count.inc(unmount_segment_label);

    // Add latency observations
    metrics.rpc_latency.observe(get_replica_label, 200);  // 200 microseconds
    metrics.rpc_latency.observe(get_replica_label, 250);  // 250 microseconds
    metrics.rpc_latency.observe(mount_segment_label, 37789);   // 37.789 ms
    metrics.rpc_latency.observe(unmount_segment_label, 7536);  // 7.536 ms

    summary = metrics.summary_metrics();

    // Check that RPC calls are recorded
    EXPECT_TRUE(summary.find("GetReplicaList: count=2") != std::string::npos);
    EXPECT_TRUE(summary.find("MountSegment: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("UnmountSegment: count=1") != std::string::npos);

    // Check percentiles are present for RPCs with data
    EXPECT_TRUE(summary.find("p95<") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos);

    std::cout << "Master Client Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, ClientMetricsSummaryTest) {
    ClientMetric metrics;

    // Add some transfer data
    metrics.transfer_metric.total_read_bytes.inc(5 * 1024 * 1024);    // 5MB
    metrics.transfer_metric.total_write_bytes.inc(10 * 1024 * 1024);  // 10MB

    metrics.transfer_metric.batch_get_latency_us.observe(1500);  // 1.5ms
    metrics.transfer_metric.batch_put_latency_us.observe(2000);  // 2ms

    // Add some RPC data
    std::array<std::string, 1> exist_key_label = {"ExistKey"};
    metrics.master_client_metric.rpc_count.inc(exist_key_label);
    metrics.master_client_metric.rpc_latency.observe(exist_key_label, 180);
    metrics.ObserveTransferOperation(TransferOperationKind::kRead, "get_buffer",
                                     2 * 1024, 220);
    metrics.ObserveTransferOperation(TransferOperationKind::kWrite, "put_batch",
                                     4 * 1024, 420);

    std::string summary = metrics.summary_metrics();

    // Should contain transfer, RPC, and interface metrics
    EXPECT_TRUE(summary.find("Transfer Metrics Summary") != std::string::npos);
    EXPECT_TRUE(summary.find("RPC Metrics Summary") != std::string::npos);
    EXPECT_TRUE(summary.find("Interface Operation Metrics Summary") !=
                std::string::npos);
    EXPECT_TRUE(summary.find("Total Read: 5.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 10.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("ExistKey: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("get_buffer: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("put_batch: count=1") != std::string::npos);
    // The build is named inline so the summary alone identifies the binary.
    EXPECT_TRUE(summary.find("Version: " + GetMooncakeStoreVersion()) !=
                std::string::npos);
    EXPECT_TRUE(summary.find(MOONCAKE_DISPLAY_VERSION) != std::string::npos);

    std::cout << "Full Client Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, ByteFormattingTest) {
    TransferMetric metrics;

    // Test different byte sizes
    metrics.total_read_bytes.inc(512);  // 512 B
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("512 B") != std::string::npos);

    metrics.total_read_bytes.inc(1024 - 512);  // Total 1024 B = 1 KB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 KB") != std::string::npos);

    metrics.total_read_bytes.inc(1024 * 1024 - 1024);  // Total 1 MB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 MB") != std::string::npos);

    metrics.total_read_bytes.inc(1024LL * 1024 * 1024 -
                                 1024 * 1024);  // Total 1 GB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 GB") != std::string::npos);
}

TEST_F(ClientMetricsTest, CompareWithSerializedMetrics) {
    ClientMetric metrics;

    // Add some data
    metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
    metrics.transfer_metric.get_latency_us.observe(200);

    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    metrics.master_client_metric.rpc_count.inc(get_replica_label);
    metrics.master_client_metric.rpc_latency.observe(get_replica_label, 250);

    // Get both summary and full serialized metrics
    std::string summary = metrics.summary_metrics();
    std::string serialized;
    metrics.serialize(serialized);

    std::cout << "\n=== Summary Metrics ===" << std::endl;
    std::cout << summary << std::endl;

    std::cout << "\n=== Full Serialized Metrics ===" << std::endl;
    std::cout << serialized << std::endl;

    // Summary should be much shorter and more readable
    EXPECT_LT(summary.length(), serialized.length());
    EXPECT_TRUE(summary.find("count=") != std::string::npos);
    EXPECT_TRUE(summary.find("p95<") != std::string::npos ||
                summary.find("No data") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos ||
                summary.find("No data") != std::string::npos);
}

TEST_F(ClientMetricsTest, HybridHistogramSerializesEachLabelOnce) {
    ylt::metric::hybrid_histogram_1t histogram(
        "request_latency", "Request latency", {10.0, 20.0}, {}, {"route"});
    histogram.observe({"alpha"}, 5);
    histogram.observe({"beta"}, 15);

    std::string serialized;
    histogram.serialize(serialized);

    EXPECT_EQ(
        CountOccurrences(serialized, "request_latency_bucket{route=\"alpha\","),
        3);
    EXPECT_EQ(
        CountOccurrences(serialized, "request_latency_bucket{route=\"beta\","),
        3);
}

TEST_F(ClientMetricsTest, ZeroSumHybridHistogramPreservesExistingMetrics) {
    ylt::metric::hybrid_histogram_1t histogram(
        "request_latency", "Request latency", {10.0}, {}, {"route"});
    histogram.observe({"idle"}, 0);
    std::string serialized = "existing_metric 1\n";

    histogram.serialize(serialized);

    EXPECT_EQ(serialized, "existing_metric 1\n");
}

TEST_F(ClientMetricsTest, BandwidthSummaryRespectsEnvFlag) {
    ScopedEnv bandwidth_env(
        ClientMetricEnvironmentVariables::MC_STORE_CLIENT_METRIC_BANDWIDTH
            .name);
    setenv(
        ClientMetricEnvironmentVariables::MC_STORE_CLIENT_METRIC_BANDWIDTH.name,
        "0", 1);
    auto metrics = ClientMetric::Create();
    ASSERT_NE(metrics, nullptr);

    metrics->transfer_metric.total_read_bytes.inc(1024);
    std::string summary = metrics->summary_metrics();
    EXPECT_TRUE(summary.find("Average Read Throughput:") == std::string::npos);
}

TEST_F(ClientMetricsTest, SummaryCanOmitMasterRpcMetrics) {
    auto metrics = ClientMetric::Create({}, false);
    ASSERT_NE(metrics, nullptr);

    metrics->ObserveTransferOperation(TransferOperationKind::kRead,
                                      "get_buffer", 1024, 200);
    std::string summary = metrics->summary_metrics();
    std::string serialized;
    metrics->serialize(serialized);

    EXPECT_TRUE(summary.find("RPC Metrics Summary") == std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_client_rpc_count") ==
                std::string::npos);
}

TEST_F(ClientMetricsTest, SerializeWithDynamicLabels) {
    auto verify = [](const std::string& str) {
        EXPECT_TRUE(str.find("instance_id=\"12345\"") != std::string::npos);
        EXPECT_TRUE(str.find("cluster_id=\"cluster1\"") != std::string::npos);
        EXPECT_TRUE(str.find("replica_id=\"replica1\"") != std::string::npos);
        EXPECT_TRUE(str.find("mount_segment_id=\"mount1\"") !=
                    std::string::npos);
    };

    std::map<std::string, std::string> static_labels = {
        {"instance_id", "12345"},
        {"cluster_id", "cluster1"},
        {"replica_id", "replica1"},
        {"mount_segment_id", "mount1"}};
    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    {
        ClientMetric metrics(0, static_labels);
        metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.transfer_metric.get_latency_us.observe(200);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.master_client_metric.rpc_count.inc(get_replica_label);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.master_client_metric.rpc_latency.observe(get_replica_label,
                                                         250);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }
}

TEST_F(ClientMetricsTest, SerializeWithoutDynamicLabels) {
    auto verify = [](const std::string& str) {
        EXPECT_TRUE(str.find("instance_id") == std::string::npos);
        EXPECT_TRUE(str.find("cluster_id") == std::string::npos);
        EXPECT_TRUE(str.find("replica_id") == std::string::npos);
        EXPECT_TRUE(str.find("mount_segment_id") == std::string::npos);
    };

    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    {
        ClientMetric metrics(0);
        metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.transfer_metric.get_latency_us.observe(200);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.master_client_metric.rpc_count.inc(get_replica_label);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.master_client_metric.rpc_latency.observe(get_replica_label,
                                                         250);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }
}

TEST_F(ClientMetricsTest, BuildInfoMetricIsSerialized) {
    ClientMetric metrics(0);

    std::string serialized;
    metrics.serialize(serialized);

    ASSERT_NE(serialized.find("mooncake_build_info{"), std::string::npos)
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

    // Info-style metric: the value is fixed at 1, so exactly one series is
    // emitted and its value follows the closing brace of the label set.
    EXPECT_EQ(CountOccurrences(serialized, "mooncake_build_info{"), 1u);
    const auto metric_pos = serialized.find("mooncake_build_info{");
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

TEST_F(ClientMetricsTest, BuildInfoMetricKeepsCallerLabels) {
    // Caller supplied labels identify the instance; the version labels are
    // added on top of them rather than replacing them.
    std::map<std::string, std::string> static_labels = {
        {"instance_id", "12345"}, {"cluster_id", "cluster1"}};
    ClientMetric metrics(0, static_labels);

    std::string serialized;
    metrics.serialize(serialized);

    const auto metric_pos = serialized.find("mooncake_build_info{");
    ASSERT_NE(metric_pos, std::string::npos);
    const auto brace_end = serialized.find('}', metric_pos);
    ASSERT_NE(brace_end, std::string::npos);
    const std::string labels =
        serialized.substr(metric_pos, brace_end - metric_pos);

    EXPECT_NE(labels.find("instance_id=\"12345\""), std::string::npos);
    EXPECT_NE(labels.find("cluster_id=\"cluster1\""), std::string::npos);
    EXPECT_NE(labels.find("version=\"" + GetMooncakeStoreVersion() + "\""),
              std::string::npos);
}

TEST_F(ClientMetricsTest, HttpMetricsEndpointsReturnData) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto metrics =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/metrics");
    EXPECT_EQ(metrics.status, 200);
    EXPECT_EQ(metrics.body.find("metrics not available"), std::string::npos);
    // A request-only client does not start the storage heartbeat.
    EXPECT_EQ(metrics.body.find("mooncake_client_master_heartbeat_status_ok"),
              std::string::npos);
    EXPECT_EQ(
        metrics.body.find(
            "mooncake_client_master_heartbeat_observation_timestamp_seconds"),
        std::string::npos);

    auto summary = FetchUrl("http://127.0.0.1:" + std::to_string(http_port) +
                            "/metrics/summary");
    EXPECT_EQ(summary.status, 200);
    EXPECT_NE(summary.body.find("Client Metrics Summary"), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HeartbeatObservationsUseClientMetricLabels) {
    ClientMetric metrics(
        0, {{"cluster_id", "cluster1"}, {"instance_id", "12345"}});
    auto& heartbeat = metrics.master_heartbeat_metric;
    heartbeat.EndConnection(heartbeat.BeginConnection(), true);
    heartbeat.Observe(heartbeat.BeginObservation(), false, 100.5);
    std::string serialized;
    metrics.serialize(serialized);
    const std::string labels =
        "{cluster_id=\"cluster1\",instance_id=\"12345\"}";
    EXPECT_NE(serialized.find("mooncake_client_master_heartbeat_status_ok" +
                              labels + " 0\n"),
              std::string::npos);
    EXPECT_NE(
        serialized.find(
            "mooncake_client_master_heartbeat_observation_timestamp_seconds" +
            labels + " 100.500000\n"),
        std::string::npos);
}

TEST_F(ClientMetricsTest, HttpHeartbeatMetricsRecoverAfterMasterRestart) {
    ScopedEnv timeout("MC_RPC_TIMEOUT_MS");
    setenv("MC_RPC_TIMEOUT_MS", "200", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_http_metadata_port(0)
                                 .build()));
    std::unordered_set<int> used_ports;
    const int http_port = GetTestPort(used_ports);
    const int client_port = GetTestPort(used_ports);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);
    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), true, http_port, 16 * 1024 * 1024);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    const std::string url =
        "http://127.0.0.1:" + std::to_string(http_port) + "/metrics";
    const std::string status_name =
        "mooncake_client_master_heartbeat_status_ok";
    const std::string timestamp_name =
        "mooncake_client_master_heartbeat_observation_timestamp_seconds";
    auto sample = [](const std::string& body, const std::string& name) {
        std::istringstream lines(body);
        std::string line;
        while (std::getline(lines, line)) {
            if (line.starts_with(name + "{") || line.starts_with(name + " "))
                return line;
        }
        return std::string{};
    };
    HttpResponse response;
    auto wait_for = [&](bool known) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        do {
            response = FetchUrl(url);
            if (response.status == 200) {
                const auto status = sample(response.body, status_name);
                const auto timestamp = sample(response.body, timestamp_name);
                if (known ? (status.ends_with(" 1") && !timestamp.empty())
                          : (status.empty() && timestamp.empty()))
                    return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    };

    ASSERT_TRUE(wait_for(true)) << response.body;
    EXPECT_NE(sample(response.body, status_name).find("client_mode=\"real\""),
              std::string::npos);
    const auto before = std::stod(
        sample(response.body, timestamp_name)
            .substr(sample(response.body, timestamp_name).rfind(' ') + 1));
    master.Stop();
    ASSERT_TRUE(wait_for(false)) << response.body;
    ASSERT_TRUE(
        master.Start(mooncake::InProcMasterConfigBuilder()
                         .set_rpc_port(master.rpc_port())
                         .set_http_metrics_port(master.http_metrics_port())
                         .set_http_metadata_port(0)
                         .build()));
    ASSERT_TRUE(wait_for(true)) << response.body;
    const auto timestamp = sample(response.body, timestamp_name);
    EXPECT_GT(std::stod(timestamp.substr(timestamp.rfind(' ') + 1)), before);
    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsConfigParserTrimsWhitespace) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    ConfigDict config = {
        {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1:" + std::to_string(client_port)},
        {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
        {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
        {CONFIG_KEY_LOCAL_BUFFER_SIZE, "0"},
        {CONFIG_KEY_PROTOCOL, "tcp"},
        {CONFIG_KEY_MASTER_SERVER_ADDR, master.master_address()},
        {CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, " true "},
        {CONFIG_KEY_CLIENT_HTTP_PORT, " " + std::to_string(http_port) + " "},
    };

    auto client = RealClient::create();
    auto setup_result = client->setup_internal(config);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto health =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/health");
    EXPECT_EQ(health.status, 200);
    EXPECT_NE(health.body.find("\"status\":\"healthy\""), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsConfigParserRejectsInvalidIntegers) {
    const char* invalid_ports[] = {
        "9300x",
        "999999999999999999999999",
    };

    for (const char* invalid_port : invalid_ports) {
        ConfigDict config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1:1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "0"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, "true"},
            {CONFIG_KEY_CLIENT_HTTP_PORT, invalid_port},
        };

        auto client = RealClient::create();
        auto setup_result = client->setup_internal(config);
        ASSERT_FALSE(setup_result.has_value()) << invalid_port;
        EXPECT_EQ(setup_result.error(), ErrorCode::INVALID_PARAMS)
            << invalid_port;
    }
}

TEST_F(ClientMetricsTest, HttpMetricsEndpointReturns503WhenMetricsDisabled) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "0", 1);

    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto metrics =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/metrics");
    EXPECT_EQ(metrics.status, 503);
    EXPECT_NE(metrics.body.find("metrics not available"), std::string::npos);

    // `/version` is served without touching the metric collector, so disabling
    // metrics must not take it down along with `/metrics`.
    auto version =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/version");
    EXPECT_EQ(version.status, 200);
    EXPECT_NE(
        version.body.find("\"version\":\"" + GetMooncakeStoreVersion() + "\""),
        std::string::npos);
    EXPECT_NE(version.body.find("display_version"), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsPortConflictDoesNotFailSetup) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int first_client_port = GetTestPort(used_ports);
    int second_client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(first_client_port, 0);
    ASSERT_GT(second_client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto first_client = RealClient::create();
    auto first_setup = SetupClientWithHttp(
        first_client, "127.0.0.1:" + std::to_string(first_client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(first_setup.has_value()) << toString(first_setup.error());

    auto second_client = RealClient::create();
    auto second_setup = SetupClientWithHttp(
        second_client, "127.0.0.1:" + std::to_string(second_client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    EXPECT_TRUE(second_setup.has_value()) << toString(second_setup.error());

    EXPECT_EQ(second_client->tearDownAll(), 0);
    EXPECT_EQ(first_client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpSsdDailyWriteBytesExportedAfterOffload) {
    ScopedEnv metric_env("MC_STORE_CLIENT_METRIC");
    ScopedEnv backend_env("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR");
    ScopedEnv bucket_keys_env("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT");
    ScopedEnv heartbeat_env("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS");
    ScopedEnv local_buf_env("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES");
    setenv("MC_STORE_CLIENT_METRIC", "1", 1);
    setenv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "bucket_storage_backend", 1);
    setenv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1", 1);
    setenv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1", 1);
    setenv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES", "1048576", 1);

    std::unordered_set<int> used_ports;
    const int http_port = GetTestPort(used_ports);
    const int client_port = GetTestPort(used_ports);
    const int rpc_port = GetTestPort(used_ports);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);
    ASSERT_GT(rpc_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(0)
                                 .set_http_metadata_port(0)
                                 .build()));

    std::error_code ec;
    const auto ssd_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_http_daily_ssd_" + std::to_string(http_port) + "_" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directories(ssd_dir, ec))
        << ec.message();
    struct DirCleanup {
        std::filesystem::path path;
        ~DirCleanup() {
            std::error_code rm_ec;
            std::filesystem::remove_all(path, rm_ec);
        }
    } cleanup{ssd_dir};

    auto client = RealClient::create();
    auto setup_result = client->setup_internal(
        "127.0.0.1:" + std::to_string(client_port), "P2PHANDSHAKE",
        16 * 1024 * 1024, 4 * 1024 * 1024, "tcp", "", master.master_address(),
        nullptr, "", rpc_port, /*enable_ssd_offload=*/true,
        /*start_offload_rpc_server=*/true, ssd_dir.string(), "default",
        /*enable_client_http_server=*/true, http_port);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto parse_metric_value =
        [](const std::string& body,
           const std::string& name) -> std::optional<int64_t> {
        std::istringstream lines(body);
        std::string line;
        while (std::getline(lines, line)) {
            if (line.starts_with(name + "{") || line.starts_with(name + " ")) {
                const auto space = line.rfind(' ');
                if (space == std::string::npos) return std::nullopt;
                try {
                    return static_cast<int64_t>(
                        std::stod(line.substr(space + 1)));
                } catch (...) {
                    return std::nullopt;
                }
            }
        }
        return std::nullopt;
    };

    const std::string metrics_url =
        "http://127.0.0.1:" + std::to_string(http_port) + "/metrics";
    const std::string summary_url =
        "http://127.0.0.1:" + std::to_string(http_port) + "/metrics/summary";

    auto initial_metrics = FetchUrl(metrics_url);
    ASSERT_EQ(initial_metrics.status, 200);
    auto initial_daily = parse_metric_value(initial_metrics.body,
                                            "mooncake_ssd_daily_write_bytes");
    ASSERT_TRUE(initial_daily.has_value()) << initial_metrics.body;
    EXPECT_EQ(*initial_daily, 0);

    auto initial_summary = FetchUrl(summary_url);
    ASSERT_EQ(initial_summary.status, 200);
    EXPECT_NE(initial_summary.body.find("SSD Daily Write: 0 B"),
              std::string::npos)
        << initial_summary.body;

    constexpr size_t kPayloadBytes = 64 * 1024;
    std::string payload(kPayloadBytes, 'd');
    ReplicateConfig rep_cfg;
    rep_cfg.replica_num = 1;
    ASSERT_EQ(client->put("http-daily-ssd-key",
                          std::span<const char>(payload.data(), payload.size()),
                          rep_cfg),
              0);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    int64_t observed_daily = 0;
    int64_t observed_total = 0;
    HttpResponse latest_metrics;
    while (std::chrono::steady_clock::now() < deadline) {
        latest_metrics = FetchUrl(metrics_url);
        if (latest_metrics.status == 200) {
            auto daily = parse_metric_value(latest_metrics.body,
                                            "mooncake_ssd_daily_write_bytes");
            auto total = parse_metric_value(latest_metrics.body,
                                            "mooncake_ssd_write_bytes_total");
            if (daily.has_value() &&
                *daily >= static_cast<int64_t>(kPayloadBytes)) {
                observed_daily = *daily;
                observed_total = total.value_or(0);
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    EXPECT_EQ(observed_daily, static_cast<int64_t>(kPayloadBytes))
        << latest_metrics.body;
    EXPECT_EQ(observed_total, static_cast<int64_t>(kPayloadBytes))
        << latest_metrics.body;

    auto final_summary = FetchUrl(summary_url);
    ASSERT_EQ(final_summary.status, 200);
    EXPECT_NE(final_summary.body.find("SSD Daily Write: 64.00 KB"),
              std::string::npos)
        << final_summary.body;

    EXPECT_EQ(client->tearDownAll(), 0);
}

}  // namespace mooncake::test
