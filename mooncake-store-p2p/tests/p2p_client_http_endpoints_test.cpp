/**
 * @file p2p_client_http_endpoints_test.cpp
 * @brief Integration tests for the P2P client HTTP data-ops endpoints
 *        (GET /get, PUT /put, DELETE /remove_local, DELETE /remove_all_local).
 *
 * Starts an in-process P2P master, brings up a single P2PClientService with
 * the HTTP server enabled on a free port, and drives the endpoints with
 * coro_http_client.
 */

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "common/network.h"
#include "client/p2p_client_config_builder.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "http_body_limit_test_helper.h"
#include "test_p2p_server_helpers.h"
#include "common/types.h"

namespace mooncake {
namespace testing {

class P2PClientHttpEndpointsTest : public ::testing::Test {
   protected:
    static std::shared_ptr<P2PClientService> CreateP2PClient(
        const std::string& host_name, uint32_t rpc_port, uint16_t http_port) {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                host_name, "P2PHANDSHAKE", "tcp", std::nullopt, master_address_,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})",
                /*local_buffer_size=*/0, nullptr, "", rpc_port,
                /*rpc_thread_num=*/2,
                /*route_cache_max_memory_bytes=*/300 * 1024 * 1024,
                /*route_cache_ttl_ms=*/60 * 1000,
                /*local_transfer_mode=*/"te",
                /*local_io_worker_num=*/32, http_port,
                /*enable_http_server=*/true)
                .value();

        auto client = std::make_shared<P2PClientService>(
            config.metadata_connstring, config.http_port,
            config.enable_http_server, config.labels);

        auto err = client->Init(config);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "P2P fixture initialization failed: " << err;
            ADD_FAILURE() << "Init failed: " << static_cast<int>(err);
            return nullptr;
        }
        EXPECT_TRUE(WaitForRoutableClient(client->GetMasterClient(),
                                          client->GetClientID()));
        return client;
    }

    static void SetUpTestSuite() {
        google::InitGoogleLogging("P2PClientHttpEndpointsTest");
        FLAGS_logtostderr = 1;

        ASSERT_TRUE(master_.Start()) << "Failed to start P2P master";
        master_address_ = master_.master_address();
        LOG(INFO) << "P2P master started at " << master_address_;

        // Take a free HTTP port to avoid colliding with the default 9003.
        const uint16_t http_port = static_cast<uint16_t>(getFreeTcpPort());
        const uint32_t rpc_port = 0;
        client_ = CreateP2PClient("localhost:18901", rpc_port, http_port);
        ASSERT_NE(client_, nullptr);
        ASSERT_TRUE(client_->IsHttpServerEnabled());
        http_base_url_ =
            "http://127.0.0.1:" + std::to_string(client_->GetHttpPort());
        LOG(INFO) << "P2P client HTTP server at " << http_base_url_;
    }

    static void TearDownTestSuite() {
        client_.reset();
        master_.Stop();
        google::ShutdownGoogleLogging();
    }

    // Build a URL like "http://127.0.0.1:PORT/get?key=k".
    static std::string Url(const std::string& path,
                           const std::string& query = "") {
        return query.empty() ? http_base_url_ + path
                             : http_base_url_ + path + "?" + query;
    }

    // Owns the response body: resp_data::resp_body is a string_view into
    // the client's internal buffer and would dangle once the client used
    // below is destroyed.
    struct HttpResponse {
        int status;
        std::string resp_body;
    };

    static HttpResponse HttpGet(const std::string& url) {
        coro_http::coro_http_client client;
        auto resp = client.get(url);
        return {resp.status, std::string(resp.resp_body)};
    }

    static HttpResponse HttpPost(const std::string& url,
                                 std::string body = "") {
        coro_http::coro_http_client client;
        auto resp = client.post(url, std::move(body),
                                coro_http::req_content_type::octet_stream);
        return {resp.status, std::string(resp.resp_body)};
    }

    static std::vector<std::string> SplitLines(std::string_view body) {
        std::vector<std::string> lines;
        size_t start = 0;
        while (start < body.size()) {
            size_t pos = body.find('\n', start);
            if (pos == std::string_view::npos) {
                lines.emplace_back(body.substr(start));
                break;
            }
            lines.emplace_back(body.substr(start, pos - start));
            start = pos + 1;
        }
        return lines;
    }

    static InProcP2PMaster master_;
    static std::string master_address_;
    static std::shared_ptr<P2PClientService> client_;
    static std::string http_base_url_;
};

InProcP2PMaster P2PClientHttpEndpointsTest::master_;
std::string P2PClientHttpEndpointsTest::master_address_;
std::shared_ptr<P2PClientService> P2PClientHttpEndpointsTest::client_ = nullptr;
std::string P2PClientHttpEndpointsTest::http_base_url_;

// ============================================================================
// /put + /get
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, HttpPutThenGet) {
    const std::string key = "http_put_then_get";
    const std::string body = "hello-from-http";

    auto put_resp = HttpPost(Url("/put", "key=" + key), body);
    ASSERT_EQ(put_resp.status, 200) << "PUT failed: status=" << put_resp.status
                                    << " body=" << put_resp.resp_body;

    auto get_resp = HttpGet(Url("/get", "key=" + key));
    ASSERT_EQ(get_resp.status, 200) << "GET failed: status=" << get_resp.status
                                    << " body=" << get_resp.resp_body;
    EXPECT_EQ(get_resp.resp_body, body);
}

TEST_F(P2PClientHttpEndpointsTest, HttpBodyLimitAppliesWithLargerBufferPool) {
    // Leave room in both pools for a write larger than the HTTP limit.
    auto config = P2PClientConfigBuilder::build_p2p_real_client(
        "localhost:" + std::to_string(getFreeTcpPort()), "P2PHANDSHAKE", "tcp",
        std::nullopt, master_address_,
        R"({"tiers": [{"type": "DRAM", "capacity": 134217728, "priority": 100}]})",
        /*local_buffer_size=*/2 * kMaxHttpBodyBytes);
    ASSERT_TRUE(config.has_value());
    config->start_local_only = true;
    config->client_rpc_port = 0;
    config->http_port = 0;
    config->local_transfer_mode = LocalTransferMode::MEMCPY;
    auto created = P2PClientService::Create(*config);
    ASSERT_TRUE(created.has_value());
    const auto port = (*created)->GetHttpPort();
    ASSERT_NE(port, 0);
    const auto base = "http://127.0.0.1:" + std::to_string(port);
    const auto put = base + "/put?key=http_body_limit";
    const auto get = base + "/get?key=http_body_limit";

    ExpectOversizedPostRejected(put);
    EXPECT_EQ(HttpGet(base + "/get_key_count").resp_body, "0");
    const auto original = HttpGet(base + "/config/write");
    ASSERT_EQ(original.status, 200);
    ExpectOversizedPostRejected(base + "/config/update_write");
    EXPECT_EQ(HttpGet(base + "/config/write").resp_body, original.resp_body);

    const auto result = HttpPost(put, std::string(kMaxHttpBodyBytes, 'x'));
    ASSERT_EQ(result.status, 200) << result.resp_body;
    const auto read = HttpGet(get);
    ASSERT_EQ(read.status, 200);
    ASSERT_EQ(read.resp_body.size(), static_cast<size_t>(kMaxHttpBodyBytes));
    EXPECT_EQ(read.resp_body.find_first_not_of('x'), std::string::npos);
}

TEST_F(P2PClientHttpEndpointsTest, HttpPutUsesCurrentWriteConfig) {
    const auto original = HttpGet(Url("/config/write"));
    ASSERT_EQ(original.status, 200);
    const auto update = Url("/config/update_write");
    const auto put = Url("/put", "key=http_runtime_write");

    // The only client in this fixture cannot satisfy a remote-only write.
    ASSERT_EQ(HttpPost(update, R"({"remote_weight":1.0})").status, 200);
    const auto blocked = HttpPost(put, "blocked");
    ASSERT_EQ(HttpPost(update, original.resp_body).status, 200);
    EXPECT_EQ(blocked.status, 500);
    EXPECT_EQ(blocked.resp_body, toString(ErrorCode::NO_AVAILABLE_CANDIDATE));

    ASSERT_EQ(HttpPost(put, "allowed").status, 200);
    EXPECT_EQ(HttpGet(Url("/get", "key=http_runtime_write")).resp_body,
              "allowed");
}

TEST_F(P2PClientHttpEndpointsTest, HttpPutRecoversAfterPoolExhaustion) {
    const auto url = Url("/put", "key=http_pool_full");
    {
        const auto& pool = client_->local_buffer_allocator_;
        ASSERT_NE(pool, nullptr);
        auto held = pool->allocate(pool->size());
        ASSERT_TRUE(held);
        EXPECT_EQ(HttpPost(url, "value").status, 400);
        EXPECT_EQ(HttpPost(url, "").status, 400);
    }
    EXPECT_EQ(HttpPost(url, "value").status, 200);
    EXPECT_EQ(HttpGet(Url("/get", "key=http_pool_full")).resp_body, "value");
}

TEST_F(P2PClientHttpEndpointsTest, HttpGetMissingKeyParam) {
    auto resp = HttpGet(Url("/get"));
    EXPECT_NE(resp.status, 200)
        << "Server unexpectedly accepted /get without ?key=";
}

TEST_F(P2PClientHttpEndpointsTest, HttpGetUnknownKey) {
    auto resp = HttpGet(Url("/get", "key=http_does_not_exist_xyz"));
    EXPECT_EQ(resp.status, 404)
        << "Unexpected status=" << resp.status << " body=" << resp.resp_body;
}

// ============================================================================
// /remove_local
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, HttpRemoveLocalCycle) {
    const std::string key = "http_remove_local_cycle";
    const std::string body = "to_be_removed_via_http";

    ASSERT_EQ(HttpPost(Url("/put", "key=" + key), body).status, 200);

    auto del_resp = HttpPost(Url("/remove_local", "key=" + key));
    ASSERT_EQ(del_resp.status, 200)
        << "DELETE failed: status=" << del_resp.status
        << " body=" << del_resp.resp_body;
    EXPECT_EQ(del_resp.resp_body, "OK");

    auto get_resp = HttpGet(Url("/get", "key=" + key));
    EXPECT_EQ(get_resp.status, 404);
}

TEST_F(P2PClientHttpEndpointsTest, HttpRemoveLocalMissingKeyParam) {
    auto resp = HttpPost(Url("/remove_local"));
    EXPECT_NE(resp.status, 200)
        << "Server unexpectedly accepted /remove_local without ?key=";
}

// ============================================================================
// /remove_all_local: PUT N → DELETE returns N → every GET returns 404.
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, HttpRemoveAllLocal) {
    // Baseline so the count assertion below is exact.
    auto baseline = HttpPost(Url("/remove_all_local"));
    ASSERT_EQ(baseline.status, 200)
        << "Baseline /remove_all_local failed: " << baseline.resp_body;

    const int kNumKeys = 4;
    std::vector<std::string> keys;
    for (int i = 0; i < kNumKeys; ++i) {
        std::string key = "http_remove_all_local_" + std::to_string(i);
        std::string body = "payload_" + std::to_string(i);
        ASSERT_EQ(HttpPost(Url("/put", "key=" + key), body).status, 200)
            << "PUT failed for " << key;
        keys.push_back(std::move(key));
    }

    auto del_resp = HttpPost(Url("/remove_all_local"));
    ASSERT_EQ(del_resp.status, 200)
        << "DELETE /remove_all_local failed: status=" << del_resp.status
        << " body=" << del_resp.resp_body;
    EXPECT_EQ(del_resp.resp_body, std::to_string(kNumKeys));

    for (const auto& key : keys) {
        auto get_resp = HttpGet(Url("/get", "key=" + key));
        EXPECT_EQ(get_resp.status, 404)
            << "Get unexpectedly returned " << get_resp.status
            << " for key=" << key;
    }
}

// ============================================================================
// /get_key_count + /get_all_keys
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, HttpGetKeyCountAndGetAllKeys) {
    // Baseline so the count assertion below is exact.
    ASSERT_EQ(HttpPost(Url("/remove_all_local")).status, 200);

    auto count_resp = HttpGet(Url("/get_key_count"));
    ASSERT_EQ(count_resp.status, 200)
        << "status=" << count_resp.status << " body=" << count_resp.resp_body;
    EXPECT_EQ(count_resp.resp_body, "0");

    auto empty_resp = HttpGet(Url("/get_all_keys"));
    ASSERT_EQ(empty_resp.status, 200);
    EXPECT_TRUE(empty_resp.resp_body.empty());

    const std::vector<std::string> keys = {"http_keys_b", "http_keys_a",
                                           "http_keys_c"};
    for (const auto& key : keys) {
        ASSERT_EQ(HttpPost(Url("/put", "key=" + key), "v_" + key).status, 200)
            << "PUT failed for " << key;
    }

    count_resp = HttpGet(Url("/get_key_count"));
    ASSERT_EQ(count_resp.status, 200);
    EXPECT_EQ(count_resp.resp_body, std::to_string(keys.size()));

    // Single-tier deployment: one entry per key; order is unspecified.
    auto list_resp = HttpGet(Url("/get_all_keys"));
    ASSERT_EQ(list_resp.status, 200);
    auto lines = SplitLines(list_resp.resp_body);
    ASSERT_EQ(lines.size(), keys.size());
    for (const auto& key : keys) {
        EXPECT_TRUE(std::find(lines.begin(), lines.end(), key) != lines.end())
            << "missing key " << key << " in /get_all_keys response";
    }

    // Count and listing drop back to zero after removing everything.
    ASSERT_EQ(HttpPost(Url("/remove_all_local")).status, 200);
    count_resp = HttpGet(Url("/get_key_count"));
    ASSERT_EQ(count_resp.status, 200);
    EXPECT_EQ(count_resp.resp_body, "0");
    list_resp = HttpGet(Url("/get_all_keys"));
    ASSERT_EQ(list_resp.status, 200);
    EXPECT_TRUE(list_resp.resp_body.empty());
}

TEST_F(P2PClientHttpEndpointsTest, HttpGetAllKeysWithLimit) {
    ASSERT_EQ(HttpPost(Url("/remove_all_local")).status, 200);
    const std::vector<std::string> keys = {"http_limit_x", "http_limit_y",
                                           "http_limit_z"};
    for (const auto& key : keys) {
        ASSERT_EQ(HttpPost(Url("/put", "key=" + key), "v").status, 200);
    }

    auto resp = HttpGet(Url("/get_all_keys", "limit=2"));
    ASSERT_EQ(resp.status, 200);
    auto lines = SplitLines(resp.resp_body);
    ASSERT_EQ(lines.size(), 2u);
    for (const auto& line : lines) {
        EXPECT_TRUE(std::find(keys.begin(), keys.end(), line) != keys.end())
            << "unexpected key " << line << " in limited listing";
    }
    EXPECT_NE(lines[0], lines[1]);

    // limit larger than the number of keys returns everything.
    resp = HttpGet(Url("/get_all_keys", "limit=100"));
    ASSERT_EQ(resp.status, 200);
    lines = SplitLines(resp.resp_body);
    ASSERT_EQ(lines.size(), keys.size());
    for (const auto& key : keys) {
        EXPECT_TRUE(std::find(lines.begin(), lines.end(), key) != lines.end())
            << "missing key " << key << " in /get_all_keys response";
    }
}

TEST_F(P2PClientHttpEndpointsTest, HttpGetAllKeysInvalidLimit) {
    EXPECT_EQ(HttpGet(Url("/get_all_keys", "limit=0")).status, 400);
    EXPECT_EQ(HttpGet(Url("/get_all_keys", "limit=abc")).status, 400);
    EXPECT_EQ(HttpGet(Url("/get_all_keys", "limit=-1")).status, 400);
}

// ============================================================================
// /metrics + /metrics/summary
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, MetricsUseConcreteClientOutput) {
    ASSERT_EQ(HttpPost(Url("/put", "key=http_metrics_probe"), "metrics").status,
              200);
    ASSERT_EQ(HttpGet(Url("/get", "key=http_metrics_probe")).status, 200);
    ASSERT_TRUE(client_->SerializeMetrics().has_value());
    ASSERT_TRUE(client_->GetSummaryMetrics().has_value());

    const auto metrics = HttpGet(Url("/metrics"));
    ASSERT_EQ(metrics.status, 200);
    EXPECT_NE(metrics.resp_body.find("mooncake_p2p_total_get_requests_total"),
              std::string::npos);
    EXPECT_NE(metrics.resp_body.find("mooncake_p2p_local_get_bytes_total"),
              std::string::npos);

    const auto summary = HttpGet(Url("/metrics/summary"));
    ASSERT_EQ(summary.status, 200);
    EXPECT_NE(summary.resp_body.find("P2P Total (per-request)"),
              std::string::npos);
    EXPECT_EQ(summary.resp_body.find("Transfer Metrics Summary"),
              std::string::npos);
}

TEST_F(P2PClientHttpEndpointsTest, DisabledMetricsPreserveErrors) {
    P2PClientService disabled_client("P2PHANDSHAKE", 0, false, {}, false);
    const auto metrics = disabled_client.SerializeMetrics();
    ASSERT_FALSE(metrics.has_value());
    EXPECT_EQ(metrics.error(), ErrorCode::INVALID_PARAMS);
    const auto summary = disabled_client.GetSummaryMetrics();
    ASSERT_FALSE(summary.has_value());
    EXPECT_EQ(summary.error(), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// /unregister + /register
// ============================================================================

TEST_F(P2PClientHttpEndpointsTest, LocalStartupCanJoinThroughHttp) {
    for (size_t senders : {0u, 1u}) {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                "localhost:" + std::to_string(getFreeTcpPort()), "P2PHANDSHAKE",
                "tcp", std::nullopt, master_address_,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})")
                .value();
        config.start_local_only = true;
        config.client_rpc_port = 0;
        config.http_port = 0;
        config.local_transfer_mode = LocalTransferMode::MEMCPY;
        config.async_sender_thread_count = senders;
        auto created = P2PClientService::Create(config);
        ASSERT_TRUE(created.has_value());
        auto local = *created;
        ASSERT_TRUE(local->IsHttpServerEnabled());
        ASSERT_NE(local->GetHttpPort(), 0);
        const auto base =
            "http://127.0.0.1:" + std::to_string(local->GetHttpPort());
        const auto key = "http-local-join-" + std::to_string(senders);
        EXPECT_EQ(local->GetHealthStatus(), "LOCAL_ONLY");
        EXPECT_EQ(master_.GetWrapped()
                      .GetMasterService()
                      .GetClientManager()
                      .GetClient(local->GetClientID()),
                  nullptr);
        ASSERT_EQ(HttpPost(base + "/put?key=" + key, "local-value").status,
                  200);
        EXPECT_EQ(HttpGet(base + "/get?key=" + key).resp_body, "local-value");
        ASSERT_EQ(HttpPost(base + "/register").status, 200);
        EXPECT_EQ(local->GetHealthStatus(), "ONLINE");
        ASSERT_TRUE(WaitForRoutableClient(local->GetMasterClient(),
                                          local->GetClientID()));
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        auto remote = HttpGet(Url("/get", "key=" + key));
        while (remote.status != 200 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            remote = HttpGet(Url("/get", "key=" + key));
        }
        EXPECT_EQ(remote.status, 200);
        EXPECT_EQ(remote.resp_body, "local-value");
        ASSERT_EQ(HttpPost(base + "/register").status, 200);
        ASSERT_EQ(HttpPost(base + "/unregister").status, 200);
        EXPECT_EQ(local->GetHealthStatus(), "LOCAL_ONLY");
        EXPECT_EQ(HttpGet(base + "/get?key=" + key).resp_body, "local-value");
    }
}

TEST_F(P2PClientHttpEndpointsTest, HttpUnregisterThenRegister) {
    // Unregister via HTTP -> 200, client switches to LOCAL_ONLY.
    auto un = HttpPost(Url("/unregister"));
    ASSERT_EQ(un.status, 200)
        << "status=" << un.status << " body=" << un.resp_body;
    EXPECT_EQ(un.resp_body, "OK");
    EXPECT_EQ(client_->GetHealthStatus(), "LOCAL_ONLY");

    // Local data ops still work while unregistered (local-only service).
    const std::string key = "http_unreg_local";
    ASSERT_EQ(HttpPost(Url("/put", "key=" + key), "v").status, 200);
    EXPECT_EQ(HttpGet(Url("/get", "key=" + key)).status, 200);

    // Re-register via HTTP -> 200, restoring routing for subsequent tests.
    auto re = HttpPost(Url("/register"));
    ASSERT_EQ(re.status, 200)
        << "status=" << re.status << " body=" << re.resp_body;
    EXPECT_EQ(re.resp_body, "OK");

    // Service readiness does not wait for historical metadata recovery.
    bool full = false;
    for (int i = 0; i < 50; ++i) {
        if (client_->GetHealthStatus() == "ONLINE") {
            full = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_TRUE(full) << "health=" << client_->GetHealthStatus();
    EXPECT_TRUE(WaitForRoutableClient(client_->GetMasterClient(),
                                      client_->GetClientID()));
}

}  // namespace testing
}  // namespace mooncake
