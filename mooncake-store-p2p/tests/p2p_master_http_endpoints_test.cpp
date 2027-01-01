/**
 * @file p2p_master_http_endpoints_test.cpp
 * @brief Integration tests for the P2P master HTTP endpoints
 *        (GET /health, GET /server_info, GET /get_key_count, GET /get_all_keys,
 *         GET /batch_query_routes, GET /metrics, GET /ha/status, GET
 * /ha/doctor).
 *
 * Brings up an in-process P2PMasterRpcService with the embedded HTTP
 * server bound to a kernel-assigned port (no RPC server)
 */

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"
#include "ha/p2p_status_http_server.h"
#include "http_body_limit_test_helper.h"
#include "master/p2p_master.h"
#include "master/p2p_rpc_service.h"
#include "common/types.h"
#include "common/utils.h"

namespace mooncake {
namespace testing {

class P2PMasterHttpEndpointsTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("P2PMasterHttpEndpointsTest");
        FLAGS_logtostderr = 1;

        P2PMasterConfig wms_cfg;
        wms_cfg.metrics.enable_reporting = false;
        wms_cfg.routes.max_clients_per_key = 0;  // no limit for P2P
        wms_cfg.metrics.http_port = 0;

        wrapped_ = std::make_unique<P2PMasterRpcService>(wms_cfg);
        ASSERT_TRUE(wrapped_->init().has_value());
        const uint16_t http_port = wrapped_->get_http_port();
        ASSERT_NE(http_port, 0);

        http_base_url_ = "http://127.0.0.1:" + std::to_string(http_port);
        LOG(INFO) << "P2P master HTTP server at " << http_base_url_;
        ASSERT_EQ(http_get_(http_base_url_ + "/health").status, 200);

        const auto server_info = http_get_(http_base_url_ + "/server_info");
        ASSERT_EQ(server_info.status, 200);
        EXPECT_NE(server_info.resp_body.find("store_version="),
                  std::string::npos);
        EXPECT_NE(server_info.resp_body.find("architecture=p2p"),
                  std::string::npos);

        // Register one client owning two P2P segments so tests can also
        // exercise keys with replicas on multiple segments.
        P2PSegment segment_a;
        // JSON must preserve both zero and full-width unsigned UUID halves.
        segment_a.id = {0, std::numeric_limits<uint64_t>::max()};
        segment_a.name = "p2p_master_http_segment_a";
        segment_a.size = SEGMENT_SIZE;
        segment_a.priority = 0;
        segment_a.memory_type = MemoryType::DRAM;
        P2PSegment segment_b = segment_a;
        segment_b.id = {std::numeric_limits<uint64_t>::max(), 0};
        segment_b.name = "p2p_master_http_segment_b";
        segment_id_a_ = segment_a.id;
        segment_id_b_ = segment_b.id;

        P2PRegisterClientRequest reg_req;
        reg_req.client_id = {std::numeric_limits<uint64_t>::max(),
                             std::numeric_limits<uint64_t>::max()};
        reg_req.ip_address = "127.0.0.1";
        reg_req.rpc_port = 50051;
        reg_req.segments = {segment_a, segment_b};
        client_id_ = reg_req.client_id;

        auto reg_res = wrapped_->register_client(reg_req);
        ASSERT_TRUE(reg_res.has_value())
            << "RegisterClient failed: " << reg_res.error();
        ASSERT_TRUE(
            wrapped_
                ->heartbeat({.client_id = client_id_,
                             .service_state = P2PClientServiceState::ONLINE})
                .has_value());

        // Tests populate keys themselves; start from an empty keyspace.
        ASSERT_EQ(wrapped_->get_master_service().get_key_count(), 0u);
    }

    static void TearDownTestSuite() {
        wrapped_.reset();
        google::ShutdownGoogleLogging();
    }

    void SetUp() override {
        // Timed doctor tests must not let the shared fixture client expire.
        P2PHeartbeatRequest request;
        request.client_id = client_id_;
        request.service_state = P2PClientServiceState::ONLINE;
        ASSERT_TRUE(wrapped_->heartbeat(request).has_value());
    }

    // Owns the response body: resp_data::resp_body is a string_view into
    // the client's internal buffer and would dangle once the client used
    // below is destroyed.
    struct HttpResponse {
        int status;
        std::string resp_body;
        std::string content_type{};
    };

    static HttpResponse http_get_(const std::string& url) {
        coro_http::coro_http_client client;
        auto resp = client.get(url);
        HttpResponse result{resp.status, std::string(resp.resp_body)};
        for (const auto& header : resp.resp_headers) {
            if (header.name == "Content-Type") {
                result.content_type = header.value;
                break;
            }
        }
        return result;
    }

    static HttpResponse http_post_(const std::string& url) {
        coro_http::coro_http_client client;
        auto resp =
            client.post(url, "", coro_http::req_content_type::octet_stream);
        return {resp.status, std::string(resp.resp_body)};
    }

    static int64_t unix_time_ms_() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    }

    static std::vector<std::string> split_lines_(std::string_view body) {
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

    // ---- HTTP accessors -------------------------------------------------

    static int64_t http_get_key_count_() {
        auto resp = http_get_(http_base_url_ + "/get_key_count");
        EXPECT_EQ(resp.status, 200) << "body=" << resp.resp_body;
        try {
            size_t consumed = 0;
            const int64_t value = std::stoll(resp.resp_body, &consumed);
            EXPECT_EQ(consumed, resp.resp_body.size())
                << "trailing garbage in /get_key_count body: "
                << resp.resp_body;
            return value;
        } catch (const std::exception&) {
            ADD_FAILURE() << "non-numeric /get_key_count body: "
                          << resp.resp_body;
            return -1;
        }
    }

    static std::vector<std::string> http_get_all_keys_() {
        auto resp = http_get_(http_base_url_ + "/get_all_keys");
        EXPECT_EQ(resp.status, 200) << "body=" << resp.resp_body;
        return split_lines_(resp.resp_body);
    }

    // ---- Data population helpers (drive the master via the service API) -

    static void add_key_(const std::string& key, size_t size,
                         const UUID& segment_id) {
        P2PPublishRouteRequest req;
        req.key = key;
        req.object_size = size;
        req.client_id = client_id_;
        req.segment_id = segment_id;
        auto res = wrapped_->publish_route(req);
        ASSERT_TRUE(res.has_value())
            << "PublishRoute failed for " << key << ": " << res.error();
    }

    static void remove_key_(const std::string& key, const UUID& segment_id) {
        P2PWithdrawRouteRequest req;
        req.key = key;
        req.client_id = client_id_;
        req.segment_id = segment_id;
        auto res = wrapped_->withdraw_route(req);
        ASSERT_TRUE(res.has_value())
            << "WithdrawRoute failed for " << key << ": " << res.error();
    }

    // ---- Prometheus text-format helpers ----------------------------------

    // Returns std::nullopt when the metric line is absent. ylt omits
    // metrics whose value is 0 and which never changed, so callers should
    // treat "absent" as 0.
    static std::optional<int64_t> parse_metric_value_(const std::string& text,
                                                      const std::string& name) {
        std::istringstream iss(text);
        std::string line;
        while (std::getline(iss, line)) {
            if (line.rfind(name + " ", 0) == 0) {
                return std::stoll(line.substr(name.size() + 1));
            }
        }
        return std::nullopt;
    }

    static int64_t get_metric_via_http_(const std::string& name) {
        auto resp = http_get_(http_base_url_ + "/metrics");
        EXPECT_EQ(resp.status, 200) << "body=" << resp.resp_body;
        return parse_metric_value_(resp.resp_body, name).value_or(0);
    }

    // ---- JSON helpers -----------------------------------------------------

    static Json::Value parse_json_(const std::string& body, const char* what) {
        Json::Value parsed;
        Json::CharReaderBuilder builder;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        std::string error;
        if (!reader->parse(body.data(), body.data() + body.size(), &parsed,
                           &error)) {
            ADD_FAILURE() << "failed to parse " << what << " JSON: " << error
                          << ", body=" << body;
        }
        return parsed;
    }

    static void expect_uuid_(const Json::Value& value, const UUID& expected) {
        ASSERT_TRUE(value.isArray());
        ASSERT_EQ(value.size(), 2u);
        ASSERT_TRUE(value[0].isUInt64());
        ASSERT_TRUE(value[1].isUInt64());
        EXPECT_EQ(value[0].asUInt64(), expected.first);
        EXPECT_EQ(value[1].asUInt64(), expected.second);
    }

    static Json::Value error_codes_(std::initializer_list<ErrorCode> codes) {
        Json::Value value(Json::arrayValue);
        for (const auto code : codes) {
            value.append(static_cast<int>(code));
        }
        return value;
    }

    static constexpr size_t SEGMENT_SIZE = 16 * 1024 * 1024;
    static std::unique_ptr<P2PMasterRpcService> wrapped_;
    static std::string http_base_url_;
    static UUID client_id_;
    static UUID segment_id_a_;
    static UUID segment_id_b_;
};

namespace {
struct HAStatusResetGuard {
    ~HAStatusResetGuard() { HAStatusManager::instance().reset(); }
};
}  // namespace

std::unique_ptr<P2PMasterRpcService> P2PMasterHttpEndpointsTest::wrapped_;
std::string P2PMasterHttpEndpointsTest::http_base_url_;
UUID P2PMasterHttpEndpointsTest::client_id_;
UUID P2PMasterHttpEndpointsTest::segment_id_a_;
UUID P2PMasterHttpEndpointsTest::segment_id_b_;

TEST_F(P2PMasterHttpEndpointsTest, HealthEndpointReturnsOk) {
    auto resp = http_get_(http_base_url_ + "/health");
    ASSERT_EQ(resp.status, 200) << "body=" << resp.resp_body;
    EXPECT_EQ(resp.resp_body, "OK");
}

TEST_F(P2PMasterHttpEndpointsTest, StandaloneExitsWhenHttpPortIsOccupied) {
    HAStatusResetGuard reset_guard;
    P2PMasterConfig config;
    config.rpc.address = "127.0.0.1";
    config.rpc.port = 0;
    config.rpc.thread_num = 1;
    config.metrics.http_port = wrapped_->get_http_port();

    P2PMaster master(config);
    auto run = std::async(std::launch::async, [&] { return master.run(); });
    if (run.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        // Unblock the RPC loop if startup incorrectly succeeded.
        P2PMaster::request_shutdown();
        FAIL() << "Master did not exit after HTTP startup failed";
    }
    EXPECT_EQ(run.get(), -1);
    EXPECT_EQ(http_get_(http_base_url_ + "/health").status, 200);
}

#ifdef STORE_USE_REDIS
TEST_F(P2PMasterHttpEndpointsTest,
       RunWithHAPublishesLocalIdentityAndDetectsViewMismatch) {
    HAStatusResetGuard reset_guard;
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.ha.election_backend = ElectionBackend::REDIS;
    config.oplog.enabled = true;
    config.cluster_id = "p2p_master_instance_id_startup_test";
    config.rpc.address = "127.0.0.1";
    config.rpc.port = 0;
    config.rpc.thread_num = 1;
    config.metrics.http_port = 0;
    config.redis.endpoint = "127.0.0.1:1";

    // Use the supervisor-facing Run path; the closed endpoint makes Redis
    // connect fail after RunWithHA has initialized status.
    P2PMaster master(config);
    EXPECT_EQ(master.run(), -1);

    auto& status = HAStatusManager::instance();
    const auto instance_id = status.snapshot().instance_id;
    EXPECT_FALSE(instance_id.empty());

    constexpr std::string_view LOCAL_ENDPOINT = "127.0.0.1:50051";
    status.configure(/*ha_enabled=*/true, config.cluster_id,
                     std::string(LOCAL_ENDPOINT));
    status.set_role_state("primary", "RUNNING");
    status.set_master_view(std::string(LOCAL_ENDPOINT), /*epoch=*/7,
                           /*timestamp_ms=*/123456789, /*ttl_sec=*/4,
                           /*instance_id=*/"another-instance");
    const auto report = status.get_doctor_report();
    const auto issue = std::find_if(
        report.issues.begin(), report.issues.end(),
        [](const auto& issue) { return issue.code == "MASTER_VIEW_MISMATCH"; });
    ASSERT_NE(issue, report.issues.end());
    EXPECT_NE(issue->message.find(instance_id), std::string::npos);
    EXPECT_NE(issue->message.find("another-instance"), std::string::npos);
}
#endif  // STORE_USE_REDIS

TEST_F(P2PMasterHttpEndpointsTest, StepdownEndpointInvokesCallback) {
    HAStatusResetGuard reset_guard;
    std::atomic<uint32_t> cooldown_sec{0};
    std::atomic<uint32_t> drain_timeout_ms{0};
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.metrics.enable_reporting = false;
    config.metrics.http_port = 0;
    P2PMasterRpcService service(config);
    HAStatusManager::instance().set_role_state("primary", "RUNNING");
    std::promise<P2PMasterRpcService::StepdownRequest> accepted_request;
    auto accepted = accepted_request.get_future();
    service.set_stepdown_callback(
        [&](const P2PMasterRpcService::StepdownRequest& request) {
            cooldown_sec.store(request.cooldown_sec);
            drain_timeout_ms.store(request.drain_timeout_ms);
            accepted_request.set_value(request);
        });
    ASSERT_TRUE(service.init().has_value());

    const auto url =
        "http://127.0.0.1:" + std::to_string(service.get_http_port()) +
        "/ha/stepdown";
    ExpectOversizedPostRejected(url);
    ASSERT_EQ(accepted.wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);

    const auto before_ms = unix_time_ms_();
    const auto steady_before = std::chrono::steady_clock::now();
    const auto response = http_post_(url);
    const auto steady_after = std::chrono::steady_clock::now();
    const auto after_ms = unix_time_ms_();
    ASSERT_EQ(response.status, 200) << "body=" << response.resp_body;
    const auto body = parse_json_(response.resp_body, "stepdown");
    EXPECT_TRUE(body["success"].asBool());
    EXPECT_TRUE(body["already_requested"].isBool());
    EXPECT_FALSE(body["already_requested"].asBool());
    EXPECT_EQ(body["cooldown_sec"].asUInt(), 30u);
    EXPECT_EQ(cooldown_sec.load(), 30u);
    EXPECT_EQ(body["drain_timeout_ms"].asUInt(), 3000u);
    EXPECT_EQ(drain_timeout_ms.load(), 3000u);
    ASSERT_TRUE(body["election_paused_until_ms"].isInt64());
    const auto deadline_ms = body["election_paused_until_ms"].asInt64();
    EXPECT_GE(deadline_ms, before_ms + 30000);
    EXPECT_LE(deadline_ms, after_ms + 30000);
    ASSERT_EQ(accepted.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    const auto request = accepted.get();
    EXPECT_EQ(request.election_paused_until_ms, deadline_ms);
    EXPECT_GE(request.election_paused_until,
              steady_before + std::chrono::seconds(30));
    EXPECT_LE(request.election_paused_until,
              steady_after + std::chrono::seconds(30));
}

TEST_F(P2PMasterHttpEndpointsTest, StepdownEndpointValidatesCooldown) {
    HAStatusResetGuard reset_guard;
    std::atomic<uint32_t> callback_count{0};
    std::atomic<uint32_t> cooldown_sec{0};
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.metrics.enable_reporting = false;
    config.metrics.http_port = 0;
    P2PMasterRpcService service(config);
    HAStatusManager::instance().set_role_state("primary", "RUNNING");
    service.set_stepdown_callback(
        [&](const P2PMasterRpcService::StepdownRequest& request) {
            cooldown_sec.store(request.cooldown_sec);
            callback_count.fetch_add(1);
        });
    ASSERT_TRUE(service.init().has_value());
    const std::string url =
        "http://127.0.0.1:" + std::to_string(service.get_http_port()) +
        "/ha/stepdown?cooldown_sec=";
    for (const auto* value : {"-1", "abc", "1x", "1.5", "3601", "4294967296"}) {
        const auto response = http_post_(url + value);
        EXPECT_EQ(response.status, 400) << value << ": " << response.resp_body;
        EXPECT_EQ(callback_count.load(), 0u);
    }
    // Rejected parameters must not latch the one-shot stepdown flag.
    const auto accepted = http_post_(url + "7");
    ASSERT_EQ(accepted.status, 200) << accepted.resp_body;
    EXPECT_EQ(
        parse_json_(accepted.resp_body, "stepdown")["cooldown_sec"].asUInt(),
        7u);
    EXPECT_EQ(cooldown_sec.load(), 7u);
    EXPECT_EQ(callback_count.load(), 1u);
    const auto deadline_ms =
        parse_json_(accepted.resp_body, "stepdown")["election_paused_until_ms"]
            .asInt64();
    // A later retry must not refresh the deadline, even with the same cooldown.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto retry = http_post_(url + "7");
    ASSERT_EQ(retry.status, 200) << retry.resp_body;
    EXPECT_EQ(
        parse_json_(retry.resp_body, "stepdown")["election_paused_until_ms"]
            .asInt64(),
        deadline_ms);
    // A duplicate request must not overwrite the accepted cooldown.
    const auto duplicate = http_post_(url + "0");
    ASSERT_EQ(duplicate.status, 200) << duplicate.resp_body;
    const auto duplicate_body = parse_json_(duplicate.resp_body, "stepdown");
    EXPECT_TRUE(duplicate_body["success"].asBool());
    EXPECT_TRUE(duplicate_body["already_requested"].asBool());
    EXPECT_EQ(duplicate_body["cooldown_sec"].asUInt(), 7u);
    EXPECT_EQ(duplicate_body["drain_timeout_ms"].asUInt(), 3000u);
    EXPECT_EQ(duplicate_body["election_paused_until_ms"].asInt64(),
              deadline_ms);
    EXPECT_EQ(cooldown_sec.load(), 7u);
    EXPECT_EQ(callback_count.load(), 1u);
}

TEST_F(P2PMasterHttpEndpointsTest, StepdownEndpointValidatesDrainTimeout) {
    HAStatusResetGuard reset_guard;
    std::atomic<uint32_t> callback_count{0};
    std::atomic<uint32_t> cooldown_sec{0};
    std::atomic<uint32_t> drain_timeout_ms{0};
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.metrics.enable_reporting = false;
    config.metrics.http_port = 0;
    P2PMasterRpcService service(config);
    HAStatusManager::instance().set_role_state("primary", "RUNNING");
    service.set_stepdown_callback(
        [&](const P2PMasterRpcService::StepdownRequest& request) {
            cooldown_sec.store(request.cooldown_sec);
            drain_timeout_ms.store(request.drain_timeout_ms);
            callback_count.fetch_add(1);
        });
    ASSERT_TRUE(service.init().has_value());
    const std::string url =
        "http://127.0.0.1:" + std::to_string(service.get_http_port()) +
        "/ha/stepdown?cooldown_sec=7&drain_timeout_ms=";
    for (const auto* value :
         {"-1", "abc", "1x", "1.5", "30001", "4294967296"}) {
        const auto response = http_post_(url + value);
        EXPECT_EQ(response.status, 400) << value << ": " << response.resp_body;
        EXPECT_NE(parse_json_(response.resp_body, "stepdown")["error"]
                      .asString()
                      .find("drain_timeout_ms"),
                  std::string::npos);
        EXPECT_EQ(callback_count.load(), 0u);
    }
    // Invalid requests must not prevent a later valid request.
    const auto accepted = http_post_(url + "1234");
    ASSERT_EQ(accepted.status, 200) << accepted.resp_body;
    const auto body = parse_json_(accepted.resp_body, "stepdown");
    EXPECT_EQ(body["cooldown_sec"].asUInt(), 7u);
    EXPECT_EQ(body["drain_timeout_ms"].asUInt(), 1234u);
    EXPECT_EQ(cooldown_sec.load(), 7u);
    EXPECT_EQ(drain_timeout_ms.load(), 1234u);
    EXPECT_EQ(callback_count.load(), 1u);
    const auto duplicate = http_post_(url + "0");
    ASSERT_EQ(duplicate.status, 200) << duplicate.resp_body;
    const auto duplicate_body = parse_json_(duplicate.resp_body, "stepdown");
    EXPECT_TRUE(duplicate_body["success"].asBool());
    EXPECT_TRUE(duplicate_body["already_requested"].asBool());
    EXPECT_EQ(duplicate_body["cooldown_sec"].asUInt(), 7u);
    EXPECT_EQ(duplicate_body["drain_timeout_ms"].asUInt(), 1234u);
    EXPECT_EQ(drain_timeout_ms.load(), 1234u);
    EXPECT_EQ(callback_count.load(), 1u);
}

TEST_F(P2PMasterHttpEndpointsTest,
       ConcurrentStepdownRequestsKeepFirstParameters) {
    HAStatusResetGuard reset_guard;
    constexpr auto TEST_TIMEOUT = std::chrono::seconds(3);
    constexpr size_t REQUESTS = 4;
    std::atomic<uint32_t> callback_count{0};
    std::atomic<uint32_t> accepted_cooldown{0};
    std::atomic<uint32_t> accepted_drain{0};
    std::atomic<int64_t> accepted_deadline_ms{0};
    std::promise<void> callback_entered;
    auto entered = callback_entered.get_future();
    std::promise<void> release_callback;
    auto released = release_callback.get_future().share();
    std::promise<void> start_requests;
    auto start = start_requests.get_future().share();
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.metrics.enable_reporting = false;
    config.metrics.http_port = 0;
    P2PMasterRpcService service(config);
    HAStatusManager::instance().set_role_state("primary", "RUNNING");
    service.set_stepdown_callback(
        [&](const P2PMasterRpcService::StepdownRequest& request) {
            if (callback_count.fetch_add(1) == 0) {
                accepted_cooldown.store(request.cooldown_sec);
                accepted_drain.store(request.drain_timeout_ms);
                accepted_deadline_ms.store(request.election_paused_until_ms);
                callback_entered.set_value();
            }
            released.wait();
        });
    ASSERT_TRUE(service.init().has_value());
    const std::string base_url =
        "http://127.0.0.1:" + std::to_string(service.get_http_port());
    const std::string url = base_url + "/ha/stepdown";
    // Establish all four connections before blocking any HTTP worker: one
    // worker also runs the accept loop. Each request reuses its connection.
    std::vector<std::unique_ptr<coro_http::coro_http_client>> clients;
    for (size_t i = 0; i < REQUESTS; ++i) {
        clients.emplace_back(std::make_unique<coro_http::coro_http_client>());
        ASSERT_EQ(clients.back()->get(base_url + "/health").status, 200);
    }
    std::vector<std::future<HttpResponse>> requests;
    {
        // Unblock the callback before any request future is destroyed, even
        // if an assertion below fails.
        struct ReleaseGatesOnExit {
            std::promise<void>& start;
            std::promise<void>& callback;
            bool started{false};
            void start_requests() {
                start.set_value();
                started = true;
            }
            ~ReleaseGatesOnExit() {
                if (!started) {
                    start.set_value();
                }
                callback.set_value();
            }
        } release_guard{start_requests, release_callback};
        for (size_t i = 0; i < REQUESTS; ++i) {
            requests.emplace_back(std::async(std::launch::async, [&, i] {
                start.wait();
                auto response = clients[i]->post(
                    url + "?cooldown_sec=" + std::to_string(7 + i) +
                        "&drain_timeout_ms=" + std::to_string(1234 + i * 1000),
                    "", coro_http::req_content_type::octet_stream);
                return HttpResponse{response.status,
                                    std::string(response.resp_body)};
            }));
        }
        release_guard.start_requests();
        const auto entered_status = entered.wait_for(TEST_TIMEOUT);
        EXPECT_EQ(entered_status, std::future_status::ready);
        if (entered_status == std::future_status::ready) {
            const size_t first = accepted_cooldown.load() - 7;
            EXPECT_LT(first, REQUESTS);
            for (size_t i = 0; i < requests.size(); ++i) {
                if (i != first) {
                    // Retries must complete while the first callback is still
                    // waiting for active RPC handlers to stop.
                    EXPECT_EQ(requests[i].wait_for(TEST_TIMEOUT),
                              std::future_status::ready);
                }
            }
            EXPECT_EQ(callback_count.load(), 1u);
        }
    }
    size_t first_responses = 0;
    for (auto& request : requests) {
        const auto response = request.get();
        EXPECT_EQ(response.status, 200) << response.resp_body;
        const auto body = parse_json_(response.resp_body, "stepdown");
        EXPECT_TRUE(body["success"].asBool());
        EXPECT_TRUE(body["already_requested"].isBool());
        if (!body["already_requested"].asBool()) {
            ++first_responses;
        }
        EXPECT_EQ(body["cooldown_sec"].asUInt(), accepted_cooldown.load());
        EXPECT_EQ(body["drain_timeout_ms"].asUInt(), accepted_drain.load());
        EXPECT_TRUE(body["election_paused_until_ms"].isInt64());
        EXPECT_GT(accepted_deadline_ms.load(), 0);
        EXPECT_EQ(body["election_paused_until_ms"].asInt64(),
                  accepted_deadline_ms.load());
    }
    EXPECT_EQ(first_responses, 1u);
    EXPECT_EQ(callback_count.load(), 1u);
    // A cached request does not bypass parameter or role validation.
    EXPECT_EQ(http_post_(url + "?drain_timeout_ms=30001").status, 400);
    HAStatusManager::instance().set_role_state("standby", "STEPPED_DOWN");
    EXPECT_EQ(http_post_(url).status, 503);
    EXPECT_EQ(callback_count.load(), 1u);
}

TEST_F(P2PMasterHttpEndpointsTest, StepdownEndpointAcceptsParameterBounds) {
    HAStatusResetGuard reset_guard;
    for (const uint32_t seconds : {0u, 3600u}) {
        std::atomic<uint32_t> cooldown_sec{1};
        std::atomic<uint32_t> drain_timeout_ms{1};
        const uint32_t timeout_ms = seconds == 0 ? 0 : 30000;
        P2PMasterConfig config;
        config.ha.enabled = true;
        config.metrics.enable_reporting = false;
        config.metrics.http_port = 0;
        P2PMasterRpcService service(config);
        HAStatusManager::instance().set_role_state("primary", "RUNNING");
        service.set_stepdown_callback(
            [&](const P2PMasterRpcService::StepdownRequest& request) {
                cooldown_sec.store(request.cooldown_sec);
                drain_timeout_ms.store(request.drain_timeout_ms);
            });
        ASSERT_TRUE(service.init().has_value());
        const auto before_ms = unix_time_ms_();
        const auto response = http_post_(
            "http://127.0.0.1:" + std::to_string(service.get_http_port()) +
            "/ha/stepdown?cooldown_sec=" + std::to_string(seconds) +
            "&drain_timeout_ms=" + std::to_string(timeout_ms));
        const auto after_ms = unix_time_ms_();
        ASSERT_EQ(response.status, 200) << response.resp_body;
        EXPECT_EQ(cooldown_sec.load(), seconds);
        EXPECT_EQ(parse_json_(response.resp_body, "stepdown")["cooldown_sec"]
                      .asUInt(),
                  seconds);
        EXPECT_EQ(drain_timeout_ms.load(), timeout_ms);
        EXPECT_EQ(
            parse_json_(response.resp_body, "stepdown")["drain_timeout_ms"]
                .asUInt(),
            timeout_ms);
        const auto body = parse_json_(response.resp_body, "stepdown");
        ASSERT_TRUE(body["election_paused_until_ms"].isInt64());
        const auto deadline_ms = body["election_paused_until_ms"].asInt64();
        EXPECT_GE(deadline_ms,
                  before_ms + static_cast<int64_t>(seconds) * 1000);
        EXPECT_LE(deadline_ms, after_ms + static_cast<int64_t>(seconds) * 1000);
    }
}

TEST_F(P2PMasterHttpEndpointsTest, StepdownEndpointRequiresRunningPrimary) {
    HAStatusResetGuard reset_guard;
    std::atomic<uint32_t> callback_count{0};
    P2PMasterConfig config;
    config.ha.enabled = true;
    config.metrics.enable_reporting = false;
    config.metrics.http_port = 0;
    P2PMasterRpcService service(config);
    service.set_stepdown_callback(
        [&](const P2PMasterRpcService::StepdownRequest&) {
            callback_count.fetch_add(1);
        });
    ASSERT_TRUE(service.init().has_value());
    const std::string url =
        "http://127.0.0.1:" + std::to_string(service.get_http_port()) +
        "/ha/stepdown";
    auto& status = HAStatusManager::instance();
    struct RejectedState {
        bool ha_enabled;
        const char* role;
        const char* state;
    };
    const RejectedState rejected_states[] = {
        {false, "primary", "RUNNING"},
        {true, "standby", "RUNNING"},
        {true, "standby", "WATCHING"},
        {true, "promoting", "PROMOTING"},
        // The active HTTP server is already listening while metadata recovery
        // runs with primary/STARTING, before business RPCs start.
        {true, "primary", "STARTING"},
        {true, "primary", "STOPPED"},
        {true, "standby", "STEPPED_DOWN"},
    };
    for (const auto& rejected : rejected_states) {
        SCOPED_TRACE(::testing::Message() << "ha=" << rejected.ha_enabled
                                          << ", role=" << rejected.role
                                          << ", state=" << rejected.state);
        status.configure(rejected.ha_enabled, config.cluster_id, "127.0.0.1:0");
        status.set_role_state(rejected.role, rejected.state);
        const auto response = http_post_(url);
        EXPECT_EQ(response.status, 503) << response.resp_body;
        const auto body = parse_json_(response.resp_body, "stepdown");
        EXPECT_FALSE(body["success"].asBool());
        EXPECT_NE(body["error"].asString().find("primary/RUNNING"),
                  std::string::npos);
        EXPECT_EQ(callback_count.load(), 0u);
    }
    // Rejected requests must not latch the stepdown request: becoming ready
    // should allow a subsequent request to reach the callback exactly once.
    status.set_role_state("primary", "RUNNING");
    const auto response = http_post_(url);
    ASSERT_EQ(response.status, 200) << response.resp_body;
    EXPECT_TRUE(
        parse_json_(response.resp_body, "stepdown")["success"].asBool());
    EXPECT_EQ(callback_count.load(), 1u);
}

TEST_F(P2PMasterHttpEndpointsTest, HAStatusEndpointReturnsCurrentState) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.configure(/*ha_enabled=*/true, "test_cluster", "127.0.0.1:50051");
    status.set_instance_id("test-instance");
    status.set_role_state("primary", "RUNNING");
    status.set_master_view("127.0.0.1:50051", 7,
                           /*timestamp_ms=*/123456789,
                           /*ttl_sec=*/4,
                           /*instance_id=*/"candidate-1");
    status.set_op_log_progress(/*applied_sequence_id=*/12,
                               /*latest_sequence_id=*/15,
                               /*trimmed_sequence_id=*/3,
                               /*gc_cursor_sequence_id=*/2);
    status.set_op_log_writer_running(true);
    status.set_op_log_write_progress(/*committed_sequence_id=*/15,
                                     /*pending=*/4,
                                     /*capacity=*/100);
    status.set_op_log_poll_success();
    status.set_snapshot_ready(true);
    status.record_registry_heartbeat(ErrorCode::OK, "");

    auto response = http_get_(http_base_url_ + "/ha/status");
    ASSERT_EQ(response.status, 200) << "body=" << response.resp_body;
    const auto body = parse_json_(response.resp_body, "/ha/status");
    EXPECT_EQ(body["ha_enabled"].asBool(), true);
    EXPECT_EQ(body["cluster_id"].asString(), "test_cluster");
    EXPECT_EQ(body["local_endpoint"].asString(), "127.0.0.1:50051");
    EXPECT_EQ(body["instance_id"].asString(), "test-instance");
    EXPECT_EQ(body["role"].asString(), "primary");
    EXPECT_EQ(body["state"].asString(), "RUNNING");
    EXPECT_EQ(body["leader_endpoint"].asString(), "127.0.0.1:50051");
    EXPECT_EQ(body["epoch"].asUInt64(), 7u);
    EXPECT_EQ(body["master_view_address"].asString(), "127.0.0.1:50051");
    EXPECT_EQ(body["master_view_endpoint"].asString(), "127.0.0.1:50051");
    EXPECT_EQ(body["master_view_epoch"].asUInt64(), 7u);
    EXPECT_EQ(body["master_view_timestamp_ms"].asInt64(), 123456789);
    EXPECT_EQ(body["master_view_updated_at_ms"].asInt64(), 123456789);
    EXPECT_EQ(body["master_view_ttl_sec"].asInt64(), 4);
    EXPECT_GT(body["master_view_age_ms"].asInt64(), 0);
    // A freshly set/refreshed master_view has positive remaining lease; the
    // old fixed-timestamp computation drifted negative under renewals.
    EXPECT_GT(body["master_view_expires_in_ms"].asInt64(), 0);
    EXPECT_EQ(body["master_view_instance_id"].asString(), "candidate-1");
    EXPECT_EQ(body["applied_sequence_id"].asUInt64(), 12u);
    EXPECT_EQ(body["oplog_applied_sequence_id"].asUInt64(), 12u);
    EXPECT_EQ(body["latest_sequence_id"].asUInt64(), 15u);
    EXPECT_EQ(body["oplog_latest_sequence_id"].asUInt64(), 15u);
    EXPECT_TRUE(body["oplog_latest_read_ok"].asBool());
    EXPECT_EQ(body["trimmed_sequence_id"].asUInt64(), 3u);
    EXPECT_EQ(body["oplog_trimmed_sequence_id"].asUInt64(), 3u);
    EXPECT_EQ(body["gc_cursor_sequence_id"].asUInt64(), 2u);
    EXPECT_EQ(body["oplog_gc_cursor_sequence_id"].asUInt64(), 2u);
    EXPECT_EQ(body["oplog_lag"].asUInt64(), 3u);
    EXPECT_EQ(body["oplog_apply_lag"].asUInt64(), 3u);
    EXPECT_EQ(body["oplog_pending_writes"].asUInt64(), 4u);
    EXPECT_EQ(body["oplog_writer_pending_writes"].asUInt64(), 4u);
    EXPECT_EQ(body["oplog_writer_queue_capacity"].asUInt64(), 100u);
    EXPECT_TRUE(body["oplog_writer_running"].asBool());
    EXPECT_EQ(body["oplog_writer_last_committed_sequence_id"].asUInt64(), 15u);
    EXPECT_GT(body["oplog_last_successful_poll_timestamp_ms"].asInt64(), 0);
    EXPECT_GE(body["oplog_poll_success_age_ms"].asInt64(), 0);
    EXPECT_EQ(body["snapshot_ready"].asBool(), true);
    EXPECT_EQ(body["registry_heartbeat_ok"].asBool(), true);
    EXPECT_EQ(body["registry_heartbeat_last_success_timestamp_ms"].asInt64(),
              body["registry_heartbeat_last_success_ms"].asInt64());
    EXPECT_EQ(body["registry_heartbeat_last_failure_timestamp_ms"].asInt64(),
              body["registry_heartbeat_last_failure_ms"].asInt64());
    EXPECT_EQ(body["status_updated_at_ms"].asInt64(),
              body["updated_at_ms"].asInt64());
    EXPECT_GT(body["updated_at_ms"].asInt64(), 0);

    auto metrics_response = http_get_(http_base_url_ + "/metrics");
    ASSERT_EQ(metrics_response.status, 200)
        << "body=" << metrics_response.resp_body;
    EXPECT_EQ(parse_metric_value_(metrics_response.resp_body, "ha_master_role")
                  .value_or(0),
              5);
    EXPECT_EQ(
        parse_metric_value_(metrics_response.resp_body, "ha_snapshot_ready")
            .value_or(0),
        1);
    EXPECT_EQ(parse_metric_value_(metrics_response.resp_body,
                                  "ha_registry_heartbeat_ok")
                  .value_or(0),
              1);
    EXPECT_EQ(parse_metric_value_(metrics_response.resp_body,
                                  "ha_oplog_applied_sequence_id"),
              std::optional<int64_t>(12));
    EXPECT_GT(parse_metric_value_(metrics_response.resp_body,
                                  "ha_status_updated_timestamp_ms")
                  .value_or(0),
              0);
}

TEST_F(P2PMasterHttpEndpointsTest,
       HADoctorReportsCurrentIssuesAndIndependentRecovery) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "127.0.0.1:50051");
    status.set_role_state("standby", "WATCHING");

    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << "body=" << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.set_doctor_issue("OPLOG_APPLY_FAILED", "seq=123: invalid payload");
    status.record_registry_heartbeat(ErrorCode::INTERNAL_ERROR,
                                     "Redis timeout");
    auto report = doctor();
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 2u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "OPLOG_APPLY_FAILED");
    EXPECT_EQ(report["issues"][0]["message"].asString(),
              "seq=123: invalid payload");
    EXPECT_EQ(report["issues"][0]["category"].asString(), "oplog");
    EXPECT_EQ(report["issues"][0]["component"].asString(), "oplog_applier");
    EXPECT_EQ(report["issues"][0]["severity"].asString(), "error");
    EXPECT_EQ(report["issues"][1]["code"].asString(),
              "REGISTRY_HEARTBEAT_FAILED");
    EXPECT_EQ(report["issues"][1]["category"].asString(), "registry");
    EXPECT_EQ(report["issues"][1]["component"].asString(),
              "registry_heartbeat");
    EXPECT_EQ(report["issues"][1]["severity"].asString(), "error");

    // Repeated failures replace the current message without accumulating.
    status.set_doctor_issue("OPLOG_APPLY_FAILED", "seq=124: invalid payload");
    status.record_registry_heartbeat(ErrorCode::OK, "");
    report = doctor();
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["message"].asString(),
              "seq=124: invalid payload");
    status.set_doctor_issue("OPLOG_APPLY_FAILED");
    report = doctor();
    EXPECT_EQ(report["health"].asString(), "ok");
    EXPECT_TRUE(report["issues"].empty());
}

TEST_F(P2PMasterHttpEndpointsTest, HADoctorExplainsElectionReadinessOnce) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "127.0.0.1:50051");
    status.set_role_state("standby", "WATCHING");
    status.set_op_log_progress(100, 120);
    status.set_doctor_issue("ELECTION_NOT_READY",
                            "ShouldElect rejected attempt");
    status.set_election_readiness_blocked(true, 100, std::nullopt, 10);
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << "body=" << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };
    auto report = doctor();
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(),
              "ELECTION_READINESS_BLOCKED");
    EXPECT_EQ(report["issues"][0]["severity"].asString(), "warning");
    EXPECT_NE(report["issues"][0]["message"].asString().find(
                  "latest_sequence_id=unknown"),
              std::string::npos);
    EXPECT_EQ(report["issues"][0]["message"].asString().find("exceeds"),
              std::string::npos);

    status.set_election_readiness_blocked(true, 100, 120, 10);
    report = doctor();
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["severity"].asString(), "warning");
    EXPECT_NE(report["issues"][0]["message"].asString().find("lag=20, max=10"),
              std::string::npos);

    status.set_election_readiness_blocked(false);
    status.set_doctor_issue("ELECTION_NOT_READY");
    report = doctor();
    EXPECT_TRUE(report["issues"].empty());
    EXPECT_EQ(report["health"].asString(), "ok");
}

TEST_F(P2PMasterHttpEndpointsTest,
       HADoctorDoesNotTreatGapsOrHistoryAsFailures) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "127.0.0.1:50051");
    status.set_last_error("An earlier snapshot attempt failed");
    status.set_op_log_progress(200, 1000, 50);
    for (const auto* state : {"SYNCING", "WATCHING", "PROMOTING"}) {
        status.set_role_state("standby", state);
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        ASSERT_EQ(response.status, 200) << "body=" << response.resp_body;
        auto report = parse_json_(response.resp_body, "/ha/doctor");
        EXPECT_TRUE(report["issues"].empty());
        EXPECT_EQ(report["health"].asString(),
                  std::string(state) == "WATCHING" ? "ok" : "unknown");
    }
}

TEST_F(P2PMasterHttpEndpointsTest, HADoctorReturnsElectionInstability) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "local");
    status.set_role_state("standby", "WATCHING");
    for (uint64_t epoch = 1; epoch <= 4; ++epoch) {
        status.set_master_view("leader", epoch);
    }
    auto response = http_get_(http_base_url_ + "/ha/doctor");
    ASSERT_EQ(response.status, 200) << response.resp_body;
    const auto report = parse_json_(response.resp_body, "/ha/doctor");
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "ELECTION_UNSTABLE");
}

TEST_F(P2PMasterHttpEndpointsTest, HADoctorHandlesLifecycleAndFatalFailure) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << "body=" << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.reset();
    EXPECT_EQ(doctor()["health"].asString(), "unknown");
    status.configure(false, "test_cluster", "127.0.0.1:50051");
    EXPECT_EQ(doctor()["health"].asString(), "unknown");
    status.configure(true, "test_cluster", "127.0.0.1:50051");
    status.set_role_state("promoting", "FAILED");
    status.set_last_error("Failed to promote: INTERNAL_ERROR");
    auto report = doctor();
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "HA_FAILED");
    EXPECT_EQ(report["issues"][0]["message"].asString(),
              "Failed to promote: INTERNAL_ERROR");
    status.set_doctor_issue("ELECTION_FAILED", "Redis unavailable");
    status.clear_doctor_issues();
    status.clear_last_error();
    status.set_role_state("starting", "INITIALIZING");
    report = doctor();
    EXPECT_EQ(report["health"].asString(), "unknown");
    EXPECT_TRUE(report["issues"].empty());
    status.set_leader("127.0.0.1:50051", 1);
    status.set_role_state("primary", "RUNNING");
    EXPECT_EQ(doctor()["health"].asString(), "ok");
}

TEST_F(P2PMasterHttpEndpointsTest,
       HADoctorKeepsIncompleteCatchupUntilRoleEnds) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "test-primary");
    status.set_role_state("primary", "STARTING");
    status.set_leader("test-primary", 1);
    status.set_master_view("test-primary", 1);
    status.set_doctor_issue("PROMOTION_CATCHUP_INCOMPLETE",
                            "oplog_applied_sequence_id=100, "
                            "oplog_latest_sequence_id=200");
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << "body=" << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.set_role_state("primary", "RUNNING");
    status.set_op_log_progress(201, 201);
    status.record_registry_heartbeat(ErrorCode::OK, "");
    auto report = doctor();
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(),
              "PROMOTION_CATCHUP_INCOMPLETE");
    EXPECT_EQ(report["issues"][0]["message"].asString(),
              "oplog_applied_sequence_id=100, oplog_latest_sequence_id=200");

    status.set_doctor_issue("OPLOG_READ_FAILED", "standby read failed");
    status.set_role_state("standby", "WATCHING");
    report = doctor();
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "OPLOG_READ_FAILED");
    status.clear_doctor_issues();
    EXPECT_EQ(doctor()["health"].asString(), "ok");
}

TEST_F(P2PMasterHttpEndpointsTest, HADoctorTimesOnlyBusyLatestStalls) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "test-primary", 1);
    status.set_leader("test-primary", 1);
    status.set_role_state("primary", "RUNNING");
    // This is the assigned primary watermark, not the writer's committed
    // latest. The stall diagnosis must use the latter.
    status.set_op_log_progress(999, 999);
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.set_op_log_writer_running(true);
    status.set_op_log_write_progress(10, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    // New pending work begins a fresh timer. Idle time is excluded.
    status.set_op_log_write_progress(10, 1);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    // Additional work cannot reset the timer while confirmed latest stalls.
    status.set_op_log_write_progress(10, 2);
    auto report = doctor();
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "OPLOG_LATEST_STALLED");
    EXPECT_NE(report["issues"][0]["message"].asString().find(
                  "latest=10, pending=2, stalled_ms="),
              std::string::npos);

    status.configure(true, "test_cluster", "test-primary", 0);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.configure(true, "test_cluster", "test-primary", 1);
    EXPECT_EQ(doctor()["health"].asString(), "degraded");

    // Confirmed progress restarts the timer while work remains busy.
    status.set_op_log_write_progress(11, 1);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "degraded");

    // Draining work disarms the timer.
    status.set_op_log_write_progress(12, 0);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");

    // A stopped writer clears cache and rejects late callbacks from the
    // previous worker.
    status.set_op_log_write_progress(12, 1);
    status.set_op_log_writer_running(false);
    status.set_op_log_write_progress(12, 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");

    // Clearing diagnostics also disarms an active writer and ignores its
    // late progress callback.
    status.set_op_log_writer_running(true);
    status.set_op_log_write_progress(12, 1);
    status.clear_doctor_issues();
    status.set_op_log_write_progress(12, 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");
}

TEST_F(P2PMasterHttpEndpointsTest, HADoctorDetectsCatchupStallAndRecovery) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "test-standby", 10, 1);
    status.set_role_state("standby", "WATCHING");
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.set_op_log_progress(100, 100);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.set_op_log_progress(100, 200);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    // Repeating the current role must preserve the stall timer.
    status.set_role_state("standby", "WATCHING");
    // More backlog cannot restart the timer.
    status.set_op_log_progress(100, 300);
    auto report = doctor();
    EXPECT_EQ(report["health"].asString(), "degraded");
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "OPLOG_CATCHUP_STALLED");
    EXPECT_NE(report["issues"][0]["message"].asString().find(
                  "oplog_applied_sequence_id=100, "
                  "oplog_latest_sequence_id=300, stalled_ms="),
              std::string::npos);
    EXPECT_NE(report["health"].asString(), "ok");

    // A failed latest read retains the last known latest.
    status.set_op_log_progress(100, std::nullopt);
    EXPECT_EQ(status.snapshot().latest_sequence_id, 300u);
    EXPECT_EQ(doctor()["health"].asString(), "degraded");
    status.set_doctor_issue("OPLOG_READ_FAILED", "Redis read failed");
    report = doctor();
    EXPECT_EQ(report["issues"].size(), 2u);

    status.configure(true, "test_cluster", "test-standby", 10, 0);
    report = doctor();
    EXPECT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(),
              std::string("OPLOG_READ_FAILED"));
    status.configure(true, "test_cluster", "test-standby", 10, 1);
    EXPECT_EQ(doctor()["issues"].size(), 2u);
    status.set_doctor_issue("OPLOG_READ_FAILED");
    report = doctor();
    ASSERT_EQ(report["issues"].size(), 1u);
    EXPECT_EQ(report["issues"][0]["code"].asString(), "OPLOG_CATCHUP_STALLED");

    // Applied progress restarts the timer without requiring a new latest.
    status.set_op_log_progress(101, std::nullopt);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    status.set_op_log_progress(101, std::nullopt);
    EXPECT_EQ(doctor()["health"].asString(), "degraded");
    status.set_op_log_progress(300, 300);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");
}

TEST_F(P2PMasterHttpEndpointsTest,
       HADoctorCatchupStallFollowsStandbyLifecycle) {
    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.reset();
    status.configure(true, "test_cluster", "test-standby", 10, 1);
    const auto doctor = [&] {
        auto response = http_get_(http_base_url_ + "/ha/doctor");
        EXPECT_EQ(response.status, 200) << response.resp_body;
        return parse_json_(response.resp_body, "/ha/doctor");
    };

    status.set_role_state("standby", "SYNCING");
    status.set_op_log_progress(10, 20);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_TRUE(doctor()["issues"].empty());
    status.set_role_state("standby", "WATCHING");

    // Unknown latest cannot initialize the timer.
    status.set_op_log_progress(10, std::nullopt);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.set_op_log_progress(10, 20);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    // No newer sample means the stall is not confirmed yet.
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.set_op_log_progress(10, 20);
    EXPECT_EQ(doctor()["health"].asString(), "degraded");

    status.set_leader("test-standby", 1);
    status.set_role_state("primary", "RUNNING");
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.set_role_state("standby", "WATCHING");
    status.set_op_log_progress(10, 20);

    // A new HA round discards the old timer and last-known latest.
    status.clear_doctor_issues();
    status.set_op_log_progress(10, std::nullopt);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    status.set_op_log_progress(10, std::nullopt);
    EXPECT_EQ(doctor()["health"].asString(), "ok");
    status.set_op_log_progress(10, 20);

    status.configure(false, "test_cluster", "test-standby", 10, 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_TRUE(doctor()["issues"].empty());
}

TEST_F(P2PMasterHttpEndpointsTest,
       GetKeyCountTracksReplicaAdditionsAndRemovals) {
    const int64_t baseline = http_get_key_count_();

    const std::vector<std::string> keys = {
        "count_test_key_0", "count_test_key_1", "count_test_key_2",
        "count_test_key_3", "count_test_key_4",
    };

    // The counter must follow every single addition.
    for (size_t i = 0; i < keys.size(); ++i) {
        add_key_(keys[i], /*size=*/1024 + i, segment_id_a_);
        EXPECT_EQ(http_get_key_count_(), baseline + static_cast<int64_t>(i) + 1)
            << "key count not updated after adding " << keys[i];
    }

    // Cross-check the HTTP value against the in-process service state.
    EXPECT_EQ(
        http_get_key_count_(),
        static_cast<int64_t>(wrapped_->get_master_service().get_key_count()));

    // Removing replicas of two keys must drop the count accordingly.
    remove_key_(keys[0], segment_id_a_);
    remove_key_(keys[1], segment_id_a_);
    EXPECT_EQ(http_get_key_count_(), baseline + 3);

    // Clean up the remaining keys; the count must return to the baseline.
    for (size_t i = 2; i < keys.size(); ++i) {
        remove_key_(keys[i], segment_id_a_);
    }
    EXPECT_EQ(http_get_key_count_(), baseline);
}

TEST_F(P2PMasterHttpEndpointsTest, GetAllKeysReturnsExactlyThePopulatedKeySet) {
    const auto baseline_lines = http_get_all_keys_();
    const std::set<std::string> baseline(baseline_lines.begin(),
                                         baseline_lines.end());
    ASSERT_EQ(baseline.size(), baseline_lines.size())
        << "baseline key listing contains duplicates";

    const std::vector<std::string> keys = {
        "allkeys_test_key_0",
        "allkeys_test_key_1",
        "allkeys_test_key_2",
        "allkeys_test_key_3",
    };
    for (size_t i = 0; i < keys.size(); ++i) {
        add_key_(keys[i], /*size=*/512 * (i + 1), segment_id_a_);
    }

    const auto lines = http_get_all_keys_();
    const std::set<std::string> got(lines.begin(), lines.end());
    ASSERT_EQ(lines.size(), got.size())
        << "duplicate keys in /get_all_keys response";

    // Exact set equality: every populated key is listed, nothing else is.
    std::set<std::string> expected = baseline;
    expected.insert(keys.begin(), keys.end());
    EXPECT_EQ(got, expected);

    // Removing one key must make it disappear from the listing.
    remove_key_(keys[0], segment_id_a_);
    const auto lines_after_remove = http_get_all_keys_();
    const std::set<std::string> got_after_remove(lines_after_remove.begin(),
                                                 lines_after_remove.end());
    expected.erase(keys[0]);
    EXPECT_EQ(got_after_remove, expected);

    // Clean up; the listing must return to the baseline set.
    for (size_t i = 1; i < keys.size(); ++i) {
        remove_key_(keys[i], segment_id_a_);
    }
    const auto final_lines = http_get_all_keys_();
    const std::set<std::string> final_set(final_lines.begin(),
                                          final_lines.end());
    EXPECT_EQ(final_set, baseline);
}

TEST_F(P2PMasterHttpEndpointsTest,
       BatchQueryRoutesReturnsDescriptorsAndErrors) {
    const std::string key0 = "batchquery_test_key_0";
    const std::string key1 = "batchquery_test_key_1";
    const std::string missing_key = "batchquery_test_missing_key";

    add_key_(key0, /*size=*/1024, segment_id_a_);
    add_key_(key1, /*size=*/2048, segment_id_b_);

    auto resp = http_get_(http_base_url_ + "/batch_query_routes?keys=" + key0 +
                          "," + key1 + "," + missing_key);
    ASSERT_EQ(resp.status, 200) << "body=" << resp.resp_body;

    const auto body = parse_json_(resp.resp_body, "batch routes");
    ASSERT_TRUE(body["responses"].isArray());
    ASSERT_EQ(body["responses"].size(), 3u);
    EXPECT_EQ(body["error_codes"], error_codes_({ErrorCode::OK, ErrorCode::OK,
                                                 ErrorCode::OBJECT_NOT_FOUND}));
    ASSERT_EQ(body["responses"][0].size(), 1u);
    ASSERT_EQ(body["responses"][1].size(), 1u);
    EXPECT_EQ(body["responses"][2], Json::Value(Json::arrayValue));
    const auto& route = body["responses"][0][0];
    expect_uuid_(route["client_id"], client_id_);
    expect_uuid_(route["segment_id"], segment_id_a_);
    EXPECT_EQ(route["ip_address"].asString(), "127.0.0.1");
    EXPECT_EQ(route["rpc_port"].asUInt(), 50051u);
    EXPECT_EQ(route["object_size"].asUInt64(), 1024u);
    expect_uuid_(body["responses"][1][0]["segment_id"], segment_id_b_);
    EXPECT_EQ(body["responses"][1][0]["object_size"].asUInt64(), 2048u);

    remove_key_(key0, segment_id_a_);
    remove_key_(key1, segment_id_b_);

    // Once removed, the same keys must now be reported as missing.
    auto resp_after_remove = http_get_(
        http_base_url_ + "/batch_query_routes?keys=" + key0 + "," + key1);
    ASSERT_EQ(resp_after_remove.status, 200)
        << "body=" << resp_after_remove.resp_body;
    const auto removed =
        parse_json_(resp_after_remove.resp_body, "removed routes");
    ASSERT_EQ(removed["responses"].size(), 2u);
    EXPECT_EQ(removed["responses"][0], Json::Value(Json::arrayValue));
    EXPECT_EQ(removed["responses"][1], Json::Value(Json::arrayValue));
    EXPECT_EQ(removed["error_codes"],
              error_codes_(
                  {ErrorCode::OBJECT_NOT_FOUND, ErrorCode::OBJECT_NOT_FOUND}));
}

TEST_F(P2PMasterHttpEndpointsTest,
       BatchQueryRoutesPreservesDuplicatePositions) {
    const std::string key = "batchquery_duplicate";
    add_key_(key, 1024, segment_id_a_);
    const auto response = http_get_(
        http_base_url_ + "/batch_query_routes?keys=" + key + "," + key);
    ASSERT_EQ(response.status, 200);
    const auto body = parse_json_(response.resp_body, "duplicate routes");
    ASSERT_EQ(body["responses"].size(), 2u);
    EXPECT_EQ(body["error_codes"],
              error_codes_({ErrorCode::OK, ErrorCode::OK}));
    for (const auto& routes : body["responses"]) {
        ASSERT_EQ(routes.size(), 1u);
        expect_uuid_(routes[0]["segment_id"], segment_id_a_);
    }
    remove_key_(key, segment_id_a_);
}

TEST_F(P2PMasterHttpEndpointsTest, CentralizedBatchQueryEndpointIsAbsent) {
    const auto response =
        http_get_(http_base_url_ + "/batch_query_keys?keys=key");
    EXPECT_EQ(response.status, 404);
}

TEST_F(P2PMasterHttpEndpointsTest, BatchQueryRoutesRejectsEmptyKeyList) {
    // No query parameter at all.
    auto resp = http_get_(http_base_url_ + "/batch_query_routes");
    ASSERT_EQ(resp.status, 400) << "body=" << resp.resp_body;
    EXPECT_NE(resp.resp_body.find("No keys provided"), std::string::npos);

    // Empty `keys` query parameter.
    auto resp_empty = http_get_(http_base_url_ + "/batch_query_routes?keys=");
    ASSERT_EQ(resp_empty.status, 400) << "body=" << resp_empty.resp_body;
}

TEST_F(P2PMasterHttpEndpointsTest, MetricsEndpointsExposeRedisHAHealthMetrics) {
    auto& ha_metrics = HAMetricManager::instance();
    ha_metrics.set_election_last_successful_renew_timestamp_ms(70);
    ha_metrics.set_oplog_last_successful_write_timestamp_ms(60);
    ha_metrics.set_oplog_consecutive_write_failures(1);
    ha_metrics.set_oplog_snapshot_ready_standby_count(2);
    ha_metrics.inc_election_renew_failures();
    const auto pipeline_failures_before =
        ha_metrics.get_oplog_redis_pipeline_batch_failures_total();
    const auto pipeline_retries_before =
        ha_metrics.get_oplog_redis_pipeline_batch_retries_total();
    ha_metrics.observe_oplog_redis_pipeline_batch_size(64);
    ha_metrics.inc_oplog_redis_pipeline_batch_failures();
    ha_metrics.inc_oplog_redis_pipeline_batch_retries();

    auto metrics_response = http_get_(http_base_url_ + "/metrics");
    ASSERT_EQ(metrics_response.status, 200)
        << "body=" << metrics_response.resp_body;
    EXPECT_EQ(metrics_response.content_type, "text/plain; version=0.0.4");
    for (const char* name : {
             "ha_election_last_successful_renew_timestamp_ms",
             "ha_oplog_last_successful_write_timestamp_ms",
             "ha_oplog_consecutive_write_failures",
             "ha_oplog_snapshot_ready_standby_count",
             "ha_election_renew_failures_total",
             "ha_oplog_redis_pipeline_batch_size_bucket",
             "ha_oplog_redis_pipeline_batch_failures_total",
             "ha_oplog_redis_pipeline_batch_retries_total",
         }) {
        EXPECT_NE(metrics_response.resp_body.find(name), std::string::npos)
            << name;
    }
    EXPECT_EQ(
        parse_metric_value_(metrics_response.resp_body,
                            "ha_oplog_redis_pipeline_batch_failures_total"),
        pipeline_failures_before + 1);
    EXPECT_EQ(
        parse_metric_value_(metrics_response.resp_body,
                            "ha_oplog_redis_pipeline_batch_retries_total"),
        pipeline_retries_before + 1);

    auto summary_response = http_get_(http_base_url_ + "/metrics/summary");
    ASSERT_EQ(summary_response.status, 200)
        << "body=" << summary_response.resp_body;
    EXPECT_EQ(summary_response.content_type, "text/plain");
    EXPECT_NE(summary_response.resp_body.find("HA Metrics Summary:"),
              std::string::npos);
    EXPECT_NE(summary_response.resp_body.find("consecutive_write_fail=1"),
              std::string::npos);
    EXPECT_NE(summary_response.resp_body.find("snapshot_ready_standby=2"),
              std::string::npos);

    ha_metrics.set_election_last_successful_renew_timestamp_ms(0);
    ha_metrics.set_oplog_last_successful_write_timestamp_ms(0);
    ha_metrics.set_oplog_consecutive_write_failures(0);
    ha_metrics.set_oplog_snapshot_ready_standby_count(0);
}

TEST_F(P2PMasterHttpEndpointsTest,
       MetricsEndpointReflectsPopulatedDataAndOperations) {
    const std::string KEY_COUNT_METRIC = "master_key_count";
    const std::string ADD_REPLICA_METRIC = "master_add_replica_requests_total";
    const std::string REMOVE_REPLICA_METRIC =
        "master_remove_replica_requests_total";

    const int64_t key_count_baseline = get_metric_via_http_(KEY_COUNT_METRIC);
    const int64_t add_baseline = get_metric_via_http_(ADD_REPLICA_METRIC);
    const int64_t remove_baseline = get_metric_via_http_(REMOVE_REPLICA_METRIC);

    const std::vector<std::string> keys = {
        "metrics_test_key_0",
        "metrics_test_key_1",
        "metrics_test_key_2",
    };
    for (const auto& key : keys) {
        add_key_(key, /*size=*/4096, segment_id_a_);
    }

    // The key-count gauge and the add-replica counter must follow the
    // populated data.
    EXPECT_EQ(get_metric_via_http_(KEY_COUNT_METRIC), key_count_baseline + 3);
    EXPECT_EQ(get_metric_via_http_(ADD_REPLICA_METRIC), add_baseline + 3);

    for (const auto& key : keys) {
        remove_key_(key, segment_id_a_);
    }

    // The gauge must drop back to the baseline and the remove-replica
    // counter must have advanced by the number of removals.
    EXPECT_EQ(get_metric_via_http_(KEY_COUNT_METRIC), key_count_baseline);
    EXPECT_EQ(get_metric_via_http_(REMOVE_REPLICA_METRIC), remove_baseline + 3);

    // Cluster data-plane series are always emitted (zero values included).
    auto resp = http_get_(http_base_url_ + "/metrics");
    ASSERT_EQ(resp.status, 200) << "body=" << resp.resp_body;
    EXPECT_NE(resp.resp_body.find("master_cluster_total_get_requests"),
              std::string::npos);
}

// Reproduces the real standby lifecycle: the supervisor-level status server
// runs while the active (primary-only) HTTP surface is absent.
TEST_F(P2PMasterHttpEndpointsTest, StatusServerServesStandbyDiagnostics) {
    P2PStatusHttpServer status_server(/*port=*/0, "127.0.0.1");
    status_server.start();
    const uint16_t status_port = status_server.port();
    ASSERT_NE(status_port, 0);
    const std::string status_base_url =
        "http://127.0.0.1:" + std::to_string(status_port);

    HAStatusResetGuard reset_guard;
    auto& status = HAStatusManager::instance();
    status.configure(/*ha_enabled=*/true, "test_cluster", "");
    status.set_role_state("standby", "WATCHING");

    // The standby only registers GET routes. YLT checks POST length before
    // routing.
    ExpectOversizedPostRejected(status_base_url + "/ha/status");

    auto health = http_get_(status_base_url + "/health");
    ASSERT_EQ(health.status, 200) << "body=" << health.resp_body;
    EXPECT_EQ(health.resp_body, "OK");

    auto ha_status = http_get_(status_base_url + "/ha/status");
    ASSERT_EQ(ha_status.status, 200) << "body=" << ha_status.resp_body;
    const auto status_body = parse_json_(ha_status.resp_body, "/ha/status");
    EXPECT_EQ(status_body["role"].asString(), "standby");
    EXPECT_EQ(status_body["state"].asString(), "WATCHING");

    auto doctor = http_get_(status_base_url + "/ha/doctor");
    ASSERT_EQ(doctor.status, 200) << "body=" << doctor.resp_body;
    const auto doctor_body = parse_json_(doctor.resp_body, "/ha/doctor");
    EXPECT_EQ(doctor_body["status"]["role"].asString(), "standby");

    auto metrics = http_get_(status_base_url + "/metrics");
    ASSERT_EQ(metrics.status, 200);
    EXPECT_EQ(metrics.content_type, "text/plain; version=0.0.4");
    auto summary = http_get_(status_base_url + "/metrics/summary");
    ASSERT_EQ(summary.status, 200);
    EXPECT_EQ(summary.content_type, "text/plain");

    // Binding to one loopback address must leave the same port available
    // on a different address. A wildcard listener would fail this probe.
    const auto expect_scoped_binding = [status_port] {
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(fd, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(0x7f000002);
        address.sin_port = htons(status_port);
        const int result =
            bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
        EXPECT_EQ(close(fd), 0);
        EXPECT_EQ(result, 0);
    };
    ASSERT_NO_FATAL_FAILURE(expect_scoped_binding());

    status_server.stop();
    P2PMasterConfig active_config;
    active_config.metrics.enable_reporting = false;
    active_config.metrics.http_port = status_port;
    active_config.metrics.host = "127.0.0.1";
    P2PMasterRpcService active(active_config);
    ASSERT_TRUE(active.init().has_value());
    ASSERT_EQ(http_get_(status_base_url + "/health").status, 200);
    ASSERT_NO_FATAL_FAILURE(expect_scoped_binding());
}

}  // namespace testing
}  // namespace mooncake
