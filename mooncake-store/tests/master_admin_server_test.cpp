#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/struct_json/json_reader.h>
#include <ylt/struct_json/json_writer.h>

#include "common/network.h"
#include "ha/ha_types.h"
#include "master_admin_service.h"
#include "master_config.h"
#include "metrics/master_metrics_summary.h"
#include "metrics/object_metrics.h"
#include "metrics/registry.h"
#include "rpc_service.h"
#include "tenant/quota_policy_store.h"
#include "types.h"
#include "version.h"

#include <ylt/reflection/user_reflect_macro.hpp>

namespace mooncake {
namespace test {

namespace {

struct HttpDfsShardCountResponse {
    bool success{false};
    int shard_count{0};
};
YLT_REFL(HttpDfsShardCountResponse, success, shard_count);

class DfsAdminEnvironment {
   public:
    explicit DfsAdminEnvironment(bool enabled) {
        root_ = std::filesystem::temp_directory_path() /
                ("mooncake_admin_dfs_" + UuidToString(generate_uuid()));
        std::filesystem::create_directories(root_);
        Set("MOONCAKE_ENABLE_DFS", enabled ? "1" : "0");
        Set("MOONCAKE_DFS_FS_ADAPTER", "posix");
        Set("MOONCAKE_DFS_ROOT_DIR", root_.string());
        Set("MOONCAKE_DFS_SHARD_COUNT", "1");
        Set("MOONCAKE_DFS_SHARD_CAPACITY", "8192");
        Set("MOONCAKE_DFS_ALIGNMENT", "4096");
        Set("MOONCAKE_DFS_EVICTION_ENABLED", "0");
        Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
    }

    ~DfsAdminEnvironment() {
        for (const auto& [key, value] : saved_) {
            if (value) {
                ::setenv(key.c_str(), value->c_str(), 1);
            } else {
                ::unsetenv(key.c_str());
            }
        }
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

   private:
    void Set(const std::string& key, const std::string& value) {
        const char* previous = ::getenv(key.c_str());
        saved_.push_back({key, previous ? std::optional<std::string>(previous)
                                        : std::nullopt});
        ::setenv(key.c_str(), value.c_str(), 1);
    }
    std::filesystem::path root_;
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

// Queue filesystem work deterministically without adding a production test
// hook. HTTP uses its own pool, so it must remain responsive while this pool
// is held. Release before destroying futures that may await queued work.
class ScopedBlockingPoolHold {
   public:
    ScopedBlockingPoolHold()
        : release_(std::make_unique<std::promise<void>>()),
          entered_(std::make_shared<std::atomic<size_t>>(0)) {
        const auto ready = release_->get_future().share();
        const auto executors =
            coro_io::g_block_io_context_pool<>().get_all_executor();
        count_ = executors.size();
        for (const auto& executor : executors) {
            asio::post(executor->get_asio_executor(),
                       [ready, entered = entered_] {
                           entered->fetch_add(1);
                           ready.wait();
                       });
        }
    }

    ~ScopedBlockingPoolHold() { Release(); }

    bool WaitUntilBlocked() const {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (entered_->load() != count_) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    void Release() {
        if (release_) {
            release_->set_value();
            release_.reset();
        }
    }

   private:
    std::unique_ptr<std::promise<void>> release_;
    std::shared_ptr<std::atomic<size_t>> entered_;
    size_t count_ = 0;
};

struct HttpCreateDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCreateDrainJobResponse, success, job_id, status, error_code,
         error_message);

struct HttpQueryDrainJobResponse {
    bool success{false};
    std::string job_id;
    int32_t type{0};
    std::string type_name;
    int32_t status{0};
    std::string status_name;
    std::string message;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpQueryDrainJobResponse, success, job_id, type, type_name, status,
         status_name, message, error_code, error_message);

struct HttpCancelDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCancelDrainJobResponse, success, job_id, status, error_code,
         error_message);

struct HttpSegmentStatusResponse {
    bool success{false};
    std::string segment;
    int32_t status{0};
    std::string status_name;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpSegmentStatusResponse, success, segment, status, status_name,
         error_code, error_message);

struct HttpErrorResponse {
    bool success{false};
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpErrorResponse, success, error_code, error_message);

struct HttpSegmentsDetailResponse {
    uint64_t total_segments{0};
};
YLT_REFL(HttpSegmentsDetailResponse, total_segments);

std::string WriteTenantQuotaPolicyForTest(
    const std::map<std::string, uint64_t>& tenant_quotas) {
    TenantQuotaPolicySnapshot snapshot;
    snapshot.tenant_quotas = tenant_quotas;
    auto path = std::filesystem::temp_directory_path() /
                ("mooncake_admin_tenant_quota_" +
                 UuidToString(generate_uuid()) + ".yaml");
    std::ofstream out(path);
    out << FormatTenantQuotaPolicyYaml(snapshot);
    return path.string();
}

}  // namespace

// =========================================================================
// MasterAdminServerTest — lightweight tests without a shared service.
// Each test that needs a server creates and destroys it within the test.
// =========================================================================

class MasterAdminServerTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int http_status;
        std::string body;
    };

    void SetUp() override {}

    void TearDown() override {}

    static std::string BaseUrl(int port) {
        return "http://127.0.0.1:" + std::to_string(port);
    }

    HttpResponse HttpGet(int port, const std::string& path) {
        coro_http::coro_http_client client;
        auto result = client.get(BaseUrl(port) + path);
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse HttpPostJson(int port, const std::string& path,
                              const std::string& body) {
        coro_http::coro_http_client client;
        auto result = client.post(BaseUrl(port) + path, body,
                                  coro_http::req_content_type::json);
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse HttpPutJson(int port, const std::string& path,
                             const std::string& body) {
        coro_http::coro_http_client client;
        auto result = async_simple::coro::syncAwait(client.async_put(
            BaseUrl(port) + path, body, coro_http::req_content_type::json));
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse HttpDelete(int port, const std::string& path) {
        coro_http::coro_http_client client;
        auto result = async_simple::coro::syncAwait(client.async_delete(
            BaseUrl(port) + path, "", coro_http::req_content_type::json));
        return {result.status, std::string(result.resp_body)};
    }
};

// =========================================================================
// Always-available endpoint tests
// =========================================================================

TEST_F(MasterAdminServerTest, DfsShardCountExpandsAndValidatesRequests) {
    DfsAdminEnvironment env(true);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 5000;
    config.enable_metric_reporting = false;
    config.client_active_ttl_sec = 3600;
    auto service = std::make_shared<WrappedMasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);
    const std::string path = "/api/v1/dfs/shard_count";

    auto before = HttpGet(port, path);
    ASSERT_EQ(before.http_status, 200);
    HttpDfsShardCountResponse parsed;
    struct_json::from_json(parsed, before.body);
    EXPECT_TRUE(parsed.success);
    EXPECT_EQ(parsed.shard_count, 1);
    for (int i = 0; i < 2; ++i) {
        auto expanded = HttpPutJson(port, path, R"({"shard_count":3})");
        ASSERT_EQ(expanded.http_status, 200);
        struct_json::from_json(parsed, expanded.body);
        EXPECT_TRUE(parsed.success);
        EXPECT_EQ(parsed.shard_count, 3);
    }
    for (const auto& invalid :
         {R"({"shard_count":2})", R"({"shard_count":0})",
          R"({"shard_count":-1})", R"({"shard_count":3.0})",
          R"({"shard_count":true})", R"({"shard_count":"3"})",
          R"({"shard_count":null})", R"({"shard_count":2147483648})",
          R"({"shard_count":3,"shard_count":4})", "{}", "[]",
          R"({"shard_count":4} trailing)"}) {
        EXPECT_EQ(HttpPutJson(port, path, invalid).http_status, 400) << invalid;
    }
    auto after = HttpGet(port, path);
    ASSERT_EQ(after.http_status, 200);
    struct_json::from_json(parsed, after.body);
    EXPECT_EQ(parsed.shard_count, 3);
    auto count = service->GetDfsShardCount();
    ASSERT_TRUE(count);
    EXPECT_EQ(*count, 3);
    admin.Stop();
}

TEST_F(MasterAdminServerTest, DfsExpansionKeepsHttpResponsiveAndDrainsOnStop) {
    DfsAdminEnvironment env(true);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 5000;
    config.enable_metric_reporting = false;
    config.client_active_ttl_sec = 3600;
    auto service = std::make_shared<WrappedMasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);
    const std::string path = "/api/v1/dfs/shard_count";

    // Declare futures first so a failed assertion releases the held workers
    // before future destruction waits for either request or shutdown.
    std::future<HttpResponse> first;
    std::future<HttpResponse> second;
    std::future<void> stopped;
    ScopedBlockingPoolHold hold;
    ASSERT_TRUE(hold.WaitUntilBlocked());
    auto expand = [&] {
        return HttpPutJson(port, path, R"({"shard_count":3})");
    };
    first = std::async(std::launch::async, expand);
    second = std::async(std::launch::async, expand);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (
        first.wait_for(std::chrono::seconds(0)) != std::future_status::ready &&
        second.wait_for(std::chrono::seconds(0)) != std::future_status::ready &&
        std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const bool first_ready =
        first.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
    auto& rejected = first_ready ? first : second;
    auto& pending = first_ready ? second : first;
    ASSERT_EQ(rejected.wait_for(std::chrono::seconds(0)),
              std::future_status::ready);
    EXPECT_EQ(rejected.get().http_status, 409);
    EXPECT_EQ(HttpGet(port, "/health").http_status, 200);
    EXPECT_EQ(pending.wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);

    stopped = std::async(std::launch::async, [&] { admin.Stop(); });
    // Stop closes the client connection, but must retain its executor until
    // the queued expansion has resumed and finished the handler.
    ASSERT_EQ(pending.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    pending.get();
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    hold.Release();
    ASSERT_EQ(stopped.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    stopped.get();
    auto count = service->GetDfsShardCount();
    ASSERT_TRUE(count);
    EXPECT_EQ(*count, 3);
}

TEST_F(MasterAdminServerTest, DfsShardCountRejectsDisabledBackend) {
    DfsAdminEnvironment env(false);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 5000;
    config.enable_metric_reporting = false;
    config.client_active_ttl_sec = 3600;
    auto service = std::make_shared<WrappedMasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);
    const std::string path = "/api/v1/dfs/shard_count";
    EXPECT_EQ(HttpGet(port, path).http_status, 409);
    EXPECT_EQ(HttpPutJson(port, path, R"({"shard_count":3})").http_status, 409);
    admin.Stop();
}

TEST_F(MasterAdminServerTest, DfsShardCountRejectsUnavailableService) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);
    const std::string path = "/api/v1/dfs/shard_count";
    EXPECT_EQ(HttpGet(port, path).http_status, 503);
    EXPECT_EQ(HttpPutJson(port, path, R"({"shard_count":3})").http_status, 503);
    admin.Stop();
}

TEST_F(MasterAdminServerTest, MetricsEndpointReturns200) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);

    auto resp = HttpGet(port, "/metrics");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("master_"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, MetricsSummaryEndpointReturns200) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);

    auto resp = HttpGet(port, "/metrics/summary");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("role="), std::string::npos);
    EXPECT_NE(resp.body.find("state="), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, HealthEndpointReturns200InStandby) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);

    auto resp = HttpGet(port, "/health");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"status\":\"ok\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"role\":\"standby\""), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, HealthEndpointReturns200InServing) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);

    auto resp = HttpGet(port, "/health");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"role\":\"leader\""), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, VersionEndpointReturnsVersion) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);

    auto resp = HttpGet(port, "/version");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"version\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"display_version\""), std::string::npos);
    EXPECT_NE(resp.body.find(GetMooncakeStoreVersion()), std::string::npos);
    EXPECT_NE(resp.body.find(MOONCAKE_DISPLAY_VERSION), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, VersionEndpointAvailableInStandby) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);

    auto resp = HttpGet(port, "/version");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find(GetMooncakeStoreVersion()), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, HealthEndpointIncludesLeaderInfoWhenSet) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);
    admin.SetObservedLeader(ha::MasterView{
        .leader_address = "10.0.0.1:19000",
        .view_version = 42,
    });

    auto resp = HttpGet(port, "/health");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"leader_address\":\"10.0.0.1:19000\""),
              std::string::npos);
    EXPECT_NE(resp.body.find("\"view_version\":42"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, RoleEndpointReturnsCorrectRoleForServing) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);

    auto resp = HttpGet(port, "/role");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "leader");

    admin.Stop();
}

TEST_F(MasterAdminServerTest, RoleEndpointReturnsCorrectRoleForStandby) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);

    auto resp = HttpGet(port, "/role");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "standby");

    admin.Stop();
}

TEST_F(MasterAdminServerTest, RoleEndpointReturnsCorrectRoleForCandidate) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kCandidate);

    auto resp = HttpGet(port, "/role");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "standby");

    admin.Stop();
}

TEST_F(MasterAdminServerTest, RoleEndpointReturnsCorrectRoleForRecovering) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kRecovering);

    auto resp = HttpGet(port, "/role");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "standby");

    admin.Stop();
}

TEST_F(MasterAdminServerTest, HaStatusEndpointReturnsCorrectState) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());

    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);
    auto resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "standby");

    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "serving");

    admin.SetRuntimeState(ha::MasterRuntimeState::kRecovering);
    resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "recovering");

    admin.SetRuntimeState(ha::MasterRuntimeState::kCatchingUp);
    resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "catching_up");

    admin.Stop();
}

TEST_F(MasterAdminServerTest, LeaderEndpointWithoutLeader) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());

    auto resp = HttpGet(port, "/leader");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"present\":false"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, LeaderEndpointWithLeader) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetObservedLeader(ha::MasterView{
        .leader_address = "192.168.1.1:19000",
        .view_version = 5,
    });

    auto resp = HttpGet(port, "/leader");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"present\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("192.168.1.1:19000"), std::string::npos);
    EXPECT_NE(resp.body.find("\"view_version\":5"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, LeaderEndpointAfterClearingLeader) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetObservedLeader(ha::MasterView{
        .leader_address = "192.168.1.1:19000",
        .view_version = 5,
    });

    auto resp = HttpGet(port, "/leader");
    EXPECT_NE(resp.body.find("\"present\":true"), std::string::npos);

    admin.SetObservedLeader(std::nullopt);
    resp = HttpGet(port, "/leader");
    EXPECT_NE(resp.body.find("\"present\":false"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, AllAlwaysAvailableEndpointsInStartingState) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStarting);

    auto metrics = HttpGet(port, "/metrics");
    EXPECT_EQ(metrics.http_status, 200);

    auto summary = HttpGet(port, "/metrics/summary");
    EXPECT_EQ(summary.http_status, 200);

    auto health = HttpGet(port, "/health");
    EXPECT_EQ(health.http_status, 200);
    EXPECT_NE(health.body.find("\"ha_state\":\"starting\""), std::string::npos);

    auto role = HttpGet(port, "/role");
    EXPECT_EQ(role.http_status, 200);
    EXPECT_EQ(role.body, "standby");

    auto ha_status = HttpGet(port, "/ha_status");
    EXPECT_EQ(ha_status.http_status, 200);
    EXPECT_EQ(ha_status.body, "starting");

    auto leader = HttpGet(port, "/leader");
    EXPECT_EQ(leader.http_status, 200);
    EXPECT_NE(leader.body.find("\"present\":false"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, AlwaysAvailableEndpointsInLeaderWarmup) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kLeaderWarmup);

    auto role = HttpGet(port, "/role");
    EXPECT_EQ(role.body, "leader");

    auto health = HttpGet(port, "/health");
    EXPECT_NE(health.body.find("\"role\":\"leader\""), std::string::npos);
    EXPECT_NE(health.body.find("\"ha_state\":\"leader_warmup\""),
              std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, RoleWithAllStates) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());

    // MasterRuntimeRoleToString groups kStarting/kStandby/kCandidate/
    // kRecovering/kCatchingUp as "standby"; only leader states are "leader".
    struct {
        ha::MasterRuntimeState state;
        std::string expected_role;
    } cases[] = {
        {ha::MasterRuntimeState::kStarting, "standby"},
        {ha::MasterRuntimeState::kStandby, "standby"},
        {ha::MasterRuntimeState::kCandidate, "standby"},
        {ha::MasterRuntimeState::kRecovering, "standby"},
        {ha::MasterRuntimeState::kCatchingUp, "standby"},
        {ha::MasterRuntimeState::kLeaderWarmup, "leader"},
        {ha::MasterRuntimeState::kServing, "leader"},
    };

    for (const auto& tc : cases) {
        admin.SetRuntimeState(tc.state);
        auto resp = HttpGet(port, "/role");
        EXPECT_EQ(resp.body, tc.expected_role)
            << "Unexpected role for state "
            << ha::MasterRuntimeStateToString(tc.state);
    }

    admin.Stop();
}

TEST_F(MasterAdminServerTest, ServiceEndpointsReturn503WhenServiceUnavailable) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kStandby);

    const std::string unavailable_msg = "service plane is not active";

    auto keys = HttpGet(port, "/get_all_keys");
    EXPECT_EQ(keys.http_status, 503);
    EXPECT_NE(keys.body.find(unavailable_msg), std::string::npos);

    auto segments = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(segments.http_status, 503);
    EXPECT_NE(segments.body.find(unavailable_msg), std::string::npos);

    auto detail = HttpGet(port, "/get_segments_detail");
    EXPECT_EQ(detail.http_status, 503);
    EXPECT_NE(detail.body.find(unavailable_msg), std::string::npos);

    auto query_seg = HttpGet(port, "/query_segment?segment=foo");
    EXPECT_EQ(query_seg.http_status, 503);
    EXPECT_NE(query_seg.body.find(unavailable_msg), std::string::npos);

    auto query_key = HttpGet(port, "/query_key?key=foo");
    EXPECT_EQ(query_key.http_status, 503);
    EXPECT_NE(query_key.body.find(unavailable_msg), std::string::npos);

    auto batch = HttpGet(port, "/batch_query_keys?keys=foo");
    EXPECT_EQ(batch.http_status, 503);
    EXPECT_NE(batch.body.find(unavailable_msg), std::string::npos);

    auto seg_status = HttpGet(port, "/api/v1/segments/status?segment=foo");
    EXPECT_EQ(seg_status.http_status, 503);
    EXPECT_NE(seg_status.body.find(unavailable_msg), std::string::npos);

    auto set_seg_status =
        HttpPutJson(port, "/api/v1/segments/status?segment=foo",
                    R"({"status":"DRAINING"})");
    EXPECT_EQ(set_seg_status.http_status, 503);
    EXPECT_NE(set_seg_status.body.find(unavailable_msg), std::string::npos);

    auto tenant_quotas = HttpGet(port, "/api/v1/tenant_quotas");
    EXPECT_EQ(tenant_quotas.http_status, 503);
    EXPECT_NE(tenant_quotas.body.find(unavailable_msg), std::string::npos);

    auto drain_create = HttpPostJson(port, "/api/v1/drain_jobs", "{}");
    EXPECT_EQ(drain_create.http_status, 503);

    // drain_jobs/query and drain_jobs/cancel validate job_id before
    // checking service availability, so we must use a valid UUID.
    std::string valid_uuid = UuidToString(generate_uuid());
    auto drain_query =
        HttpGet(port, "/api/v1/drain_jobs/query?job_id=" + valid_uuid);
    EXPECT_EQ(drain_query.http_status, 503);

    auto drain_cancel = HttpPostJson(
        port, "/api/v1/drain_jobs/cancel?job_id=" + valid_uuid, "");
    EXPECT_EQ(drain_cancel.http_status, 503);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, TenantQuotaAdminLifecycleEndpoints) {
    const std::string policy_path = WriteTenantQuotaPolicyForTest({});
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    svc_config.enable_multi_tenants = true;
    svc_config.tenant_quota_connector_type = "file";
    svc_config.tenant_quota_connector_uri = policy_path;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "quota_admin_segment";
    segment.base = 0x600000000;
    segment.size = 2000;
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto upsert = HttpPutJson(port, "/api/v1/tenant_quotas?tenant_id=tenant-a",
                              "{\"requested_quota_bytes\":800}");
    EXPECT_EQ(upsert.http_status, 200);
    EXPECT_NE(upsert.body.find("\"tenant_id\":\"tenant-a\""),
              std::string::npos);
    EXPECT_NE(upsert.body.find("\"requested_quota_bytes\":800"),
              std::string::npos);
    EXPECT_NE(upsert.body.find("\"effective_quota_bytes\":800"),
              std::string::npos);
    EXPECT_NE(upsert.body.find("\"has_explicit_policy\":true"),
              std::string::npos);

    auto list = HttpGet(port, "/api/v1/tenant_quotas");
    EXPECT_EQ(list.http_status, 200);
    EXPECT_NE(list.body.find("\"tenant_id\":\"tenant-a\""), std::string::npos);

    auto one = HttpGet(port, "/api/v1/tenant_quotas?tenant_id=tenant-a");
    EXPECT_EQ(one.http_status, 200);
    EXPECT_NE(one.body.find("\"charged_bytes\":0"), std::string::npos);
    EXPECT_NE(one.body.find("\"admission_closed\":false"), std::string::npos);
    EXPECT_NE(one.body.find("\"over_quota\":false"), std::string::npos);

    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto put =
        service->PutStart(client_id, "quota_admin_key", 100, cfg, "tenant-a");
    ASSERT_TRUE(put.has_value()) << toString(put.error());
    ASSERT_TRUE(service
                    ->PutEnd(client_id,
                             ObjectMeta{"quota_admin_key", std::nullopt},
                             ReplicaType::MEMORY, "tenant-a")
                    .has_value());

    auto metrics = HttpGet(port, "/metrics");
    EXPECT_EQ(metrics.http_status, 200);
    EXPECT_NE(
        metrics.body.find(
            "mooncake_tenant_quota_charged_bytes{tenant_id=\"tenant-a\"} 100"),
        std::string::npos);
    EXPECT_NE(metrics.body.find(
                  "mooncake_tenant_quota_admission_closed{tenant_id=\"tenant-a"
                  "\"} 0"),
              std::string::npos);
    EXPECT_EQ(metrics.body.find("mooncake_tenant_quota_reserved_bytes"),
              std::string::npos);
    EXPECT_EQ(metrics.body.find("mooncake_tenant_quota_used_bytes"),
              std::string::npos);

    auto delete_non_empty =
        HttpDelete(port, "/api/v1/tenant_quotas?tenant_id=tenant-a");
    EXPECT_EQ(delete_non_empty.http_status, 409);
    EXPECT_NE(delete_non_empty.body.find("TENANT_NOT_EMPTY"),
              std::string::npos);

    ASSERT_TRUE(service->Remove("quota_admin_key", /*force=*/true, "tenant-a")
                    .has_value());

    auto deleted = HttpDelete(port, "/api/v1/tenant_quotas?tenant_id=tenant-a");
    EXPECT_EQ(deleted.http_status, 200);

    auto missing = HttpGet(port, "/api/v1/tenant_quotas?tenant_id=tenant-a");
    EXPECT_EQ(missing.http_status, 404);

    admin.Stop();
    std::filesystem::remove(policy_path);
}

TEST_F(MasterAdminServerTest, TenantQuotaAdminValidationErrors) {
    const std::string policy_path = WriteTenantQuotaPolicyForTest({});
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    svc_config.enable_multi_tenants = true;
    svc_config.tenant_quota_connector_type = "file";
    svc_config.tenant_quota_connector_uri = policy_path;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto missing_tenant = HttpPutJson(port, "/api/v1/tenant_quotas",
                                      "{\"requested_quota_bytes\":100}");
    EXPECT_EQ(missing_tenant.http_status, 400);

    auto empty_tenant = HttpPutJson(port, "/api/v1/tenant_quotas?tenant_id=",
                                    "{\"requested_quota_bytes\":100}");
    EXPECT_EQ(empty_tenant.http_status, 400);

    auto zero_explicit =
        HttpPutJson(port, "/api/v1/tenant_quotas?tenant_id=tenant-a",
                    "{\"requested_quota_bytes\":0}");
    EXPECT_EQ(zero_explicit.http_status, 400);

    auto above_atomic_range =
        HttpPutJson(port, "/api/v1/tenant_quotas?tenant_id=tenant-a",
                    "{\"requested_quota_bytes\":9223372036854775808}");
    EXPECT_EQ(above_atomic_range.http_status, 400);

    auto reserved_tenant =
        HttpGet(port, "/api/v1/tenant_quotas?tenant_id=_system");
    EXPECT_EQ(reserved_tenant.http_status, 400);

    auto missing_query =
        HttpGet(port, "/api/v1/tenant_quotas?tenant_id=missing");
    EXPECT_EQ(missing_query.http_status, 404);

    admin.Stop();
    std::filesystem::remove(policy_path);
}

TEST_F(MasterAdminServerTest,
       TenantQuotaMetricsHandleLargeRequestedSumsWithoutOverflow) {
    const std::string policy_path = WriteTenantQuotaPolicyForTest({});
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    svc_config.enable_multi_tenants = true;
    svc_config.tenant_quota_connector_type = "file";
    svc_config.tenant_quota_connector_uri = policy_path;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "quota_overflow_segment";
    segment.base = 0x700000000;
    segment.size = 2000;
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    // Second instance with no service delegate verifies per-instance isolation.
    int isolated_port = getFreeTcpPort();
    MasterAdminServer isolated_admin(static_cast<uint16_t>(isolated_port),
                                     false);
    ASSERT_TRUE(isolated_admin.Start());

    auto extract_metric_value = [](const std::string& body,
                                   const std::string& metric_name) {
        const std::string prefix = "\n" + metric_name + " ";
        size_t pos = body.find(prefix);
        if (pos == std::string::npos) {
            return std::string{};
        }
        pos += prefix.size();
        const size_t end = body.find('\n', pos);
        return body.substr(pos, end == std::string::npos ? end : end - pos);
    };

    // 1. Two legal 2^62 policies sum to 2^63 (INT64_MAX + 1): must remain
    // exact unsigned 9223372036854775808, not overflow to -9223372036854775808.
    constexpr const char* kTwoPow62 = "4611686018427387904";
    ASSERT_EQ(HttpPutJson(
                  port, "/api/v1/tenant_quotas?tenant_id=tenant-a",
                  std::string("{\"requested_quota_bytes\":") + kTwoPow62 + "}")
                  .http_status,
              200);
    ASSERT_EQ(HttpPutJson(
                  port, "/api/v1/tenant_quotas?tenant_id=tenant-b",
                  std::string("{\"requested_quota_bytes\":") + kTwoPow62 + "}")
                  .http_status,
              200);

    auto metrics = HttpGet(port, "/metrics");
    ASSERT_EQ(metrics.http_status, 200);
    EXPECT_NE(metrics.body.find(
                  "mooncake_tenant_quota_requested_bytes{tenant_id=\"tenant-a\""
                  "} 4611686018427387904\n"),
              std::string::npos);
    EXPECT_NE(metrics.body.find(
                  "mooncake_tenant_quota_requested_bytes{tenant_id=\"tenant-b\""
                  "} 4611686018427387904\n"),
              std::string::npos);
    EXPECT_EQ(extract_metric_value(metrics.body,
                                   "mooncake_tenant_quota_requested_bytes_sum"),
              "9223372036854775808");

    auto isolated_metrics = HttpGet(isolated_port, "/metrics");
    ASSERT_EQ(isolated_metrics.http_status, 200);
    EXPECT_EQ(isolated_metrics.body.find("tenant-a"), std::string::npos);
    EXPECT_EQ(
        isolated_metrics.body.find("mooncake_tenant_quota_requested_bytes_sum"),
        std::string::npos);

    // 2. Two INT64_MAX (2^63 - 1) policies sum to 2^64 - 2: exact uint64_t.
    constexpr const char* kInt64Max = "9223372036854775807";
    ASSERT_EQ(HttpPutJson(
                  port, "/api/v1/tenant_quotas?tenant_id=tenant-a",
                  std::string("{\"requested_quota_bytes\":") + kInt64Max + "}")
                  .http_status,
              200);
    ASSERT_EQ(HttpPutJson(
                  port, "/api/v1/tenant_quotas?tenant_id=tenant-b",
                  std::string("{\"requested_quota_bytes\":") + kInt64Max + "}")
                  .http_status,
              200);

    metrics = HttpGet(port, "/metrics");
    ASSERT_EQ(metrics.http_status, 200);
    EXPECT_NE(metrics.body.find(
                  "mooncake_tenant_quota_requested_bytes{tenant_id=\"tenant-a\""
                  "} 9223372036854775807\n"),
              std::string::npos);
    EXPECT_EQ(extract_metric_value(metrics.body,
                                   "mooncake_tenant_quota_requested_bytes_sum"),
              "18446744073709551614");

    // 3. Three INT64_MAX policies exceed UINT64_MAX (~2.767e19): must emit a
    // finite positive double gauge without wrapping modulo 2^64.
    ASSERT_EQ(HttpPutJson(
                  port, "/api/v1/tenant_quotas?tenant_id=tenant-c",
                  std::string("{\"requested_quota_bytes\":") + kInt64Max + "}")
                  .http_status,
              200);

    metrics = HttpGet(port, "/metrics");
    ASSERT_EQ(metrics.http_status, 200);
    const std::string over_u64 = extract_metric_value(
        metrics.body, "mooncake_tenant_quota_requested_bytes_sum");
    ASSERT_FALSE(over_u64.empty());
    EXPECT_NE(over_u64.front(), '-');
    const double parsed = std::stod(over_u64);
    EXPECT_TRUE(std::isfinite(parsed));
    EXPECT_GT(parsed, 2.7e19);
    EXPECT_LT(parsed, 2.8e19);

    isolated_admin.Stop();
    admin.Stop();
    std::filesystem::remove(policy_path);
}

TEST_F(MasterAdminServerTest, TenantQuotaAdminDisabledModeReturns409) {
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    svc_config.enable_multi_tenants = false;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto list = HttpGet(port, "/api/v1/tenant_quotas");
    EXPECT_EQ(list.http_status, 409);
    EXPECT_NE(list.body.find("UNAVAILABLE_IN_CURRENT_MODE"), std::string::npos);

    admin.Stop();
}

// =========================================================================
// MasterAdminServerWithServiceTest — reuses a single server+service across
// all tests via SetUpTestSuite / TearDownTestSuite for fast execution.
// =========================================================================

class MasterAdminServerWithServiceTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int http_status;
        std::string body;
    };

    static void SetUpTestSuite() {
        WrappedMasterServiceConfig svc_config;
        svc_config.default_kv_lease_ttl = 5000;
        svc_config.enable_metric_reporting = false;
        svc_config.client_active_ttl_sec =
            3600;  // prevent client expiry in slow CI
        service_ = std::make_shared<WrappedMasterService>(svc_config);
        ASSERT_EQ(ErrorCode::OK, service_->Start());

        segment_.id = generate_uuid();
        segment_.name = "admin_test_segment";
        segment_.base = 0x300000000;
        segment_.size = 8 * 1024 * 1024;
        UUID client_id = generate_uuid();
        (void)service_->MountSegment(segment_, client_id);

        ReplicateConfig cfg;
        cfg.replica_num = 1;
        auto ps = service_->PutStart(client_id, kDefaultKey, 1024, cfg);
        if (ps.has_value()) {
            (void)service_->PutEnd(client_id,
                                   ObjectMeta{kDefaultKey, std::nullopt},
                                   ReplicaType::MEMORY);
        }

        port_ = getFreeTcpPort();
        admin_ = std::make_unique<MasterAdminServer>(
            static_cast<uint16_t>(port_), false);
        ASSERT_TRUE(admin_->Start());
        admin_->SetRuntimeState(ha::MasterRuntimeState::kServing);
        admin_->SetServiceDelegate(service_);
        admin_->SetServiceAvailable(true);
    }

    static void TearDownTestSuite() {
        if (admin_) {
            admin_->Stop();
            admin_.reset();
        }
        service_.reset();
    }

    HttpResponse HttpGet(const std::string& path) {
        coro_http::coro_http_client client;
        auto result = client.get(BaseUrl() + path);
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse HttpPostJson(const std::string& path,
                              const std::string& body) {
        coro_http::coro_http_client client;
        auto result = client.post(BaseUrl() + path, body,
                                  coro_http::req_content_type::json);
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse HttpPutJson(const std::string& path, const std::string& body) {
        coro_http::coro_http_client client;
        auto result = async_simple::coro::syncAwait(client.async_put(
            BaseUrl() + path, body, coro_http::req_content_type::json));
        return {result.status, std::string(result.resp_body)};
    }

    static std::string BaseUrl() {
        return "http://127.0.0.1:" + std::to_string(port_);
    }

    static std::shared_ptr<WrappedMasterService> service_;
    static std::unique_ptr<MasterAdminServer> admin_;
    static int port_;
    static Segment segment_;
    static constexpr const char* kDefaultKey = "admin_test_key";
};

std::shared_ptr<WrappedMasterService>
    MasterAdminServerWithServiceTest::service_;
std::unique_ptr<MasterAdminServer> MasterAdminServerWithServiceTest::admin_;
int MasterAdminServerWithServiceTest::port_ = 0;
Segment MasterAdminServerWithServiceTest::segment_;

// -----------------------------------------------------------------------
// GET /get_all_keys
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, StandaloneSoftPinHttp) {
    auto pin = HttpPostJson("/api/v1/soft_pin",
                            std::string("{\"keys\":[\"") + kDefaultKey +
                                "\",\"absent-pin-key\"],\"ttl_ms\":60000}");
    ASSERT_EQ(pin.http_status, 200);
    EXPECT_NE(pin.body.find("\"error_code\":0"), std::string::npos);
    EXPECT_NE(pin.body.find("-704"), std::string::npos);
    auto unpin =
        HttpPostJson("/api/v1/soft_unpin",
                     std::string("{\"keys\":[\"") + kDefaultKey + "\"]}");
    ASSERT_EQ(unpin.http_status, 200);
    EXPECT_NE(unpin.body.find("\"error_code\":0"), std::string::npos);
    EXPECT_TRUE(service_->ExistKey(kDefaultKey).value());
    for (const auto& body :
         {"not-json", "{}", "{\"keys\":[\"a\"]}", "{\"keys\":[],\"ttl_ms\":1}",
          "{\"keys\":[\"a\"],\"ttl_ms\":-1}"}) {
        EXPECT_EQ(HttpPostJson("/api/v1/soft_pin", body).http_status, 400);
    }
    EXPECT_EQ(
        HttpPostJson("/api/v1/soft_unpin", "{\"keys\":[\"a\"],\"ttl_ms\":1}")
            .http_status,
        400);
}

TEST_F(MasterAdminServerWithServiceTest,
       SoftPinRejectsTrailingContentWithoutChangingState) {
    const auto pin =
        std::string("{\"keys\":[\"") + kDefaultKey + "\"],\"ttl_ms\":60000}";
    const auto unpin = std::string("{\"keys\":[\"") + kDefaultKey + "\"]}";
    ASSERT_EQ(HttpPostJson("/api/v1/soft_unpin", unpin).http_status, 200);
    const auto baseline = master_soft_pin_key_count.Value();
    const std::vector<std::string> suffixes = {
        " trailing-garbage", " {}", "\n[]", std::string(1, '\0'), "\v"};
    for (const auto& suffix : suffixes) {
        EXPECT_EQ(HttpPostJson("/api/v1/soft_pin", pin + suffix).http_status,
                  400);
        EXPECT_EQ(master_soft_pin_key_count.Value(), baseline);
    }
    ASSERT_EQ(HttpPostJson("/api/v1/soft_pin", pin + " \t\r\n").http_status,
              200);
    ASSERT_EQ(master_soft_pin_key_count.Value(), baseline + 1);
    for (const auto& suffix : suffixes) {
        EXPECT_EQ(
            HttpPostJson("/api/v1/soft_unpin", unpin + suffix).http_status,
            400);
        EXPECT_EQ(master_soft_pin_key_count.Value(), baseline + 1);
    }
    ASSERT_EQ(HttpPostJson("/api/v1/soft_unpin", unpin + " \t\r\n").http_status,
              200);
    EXPECT_EQ(master_soft_pin_key_count.Value(), baseline);
}

TEST_F(MasterAdminServerWithServiceTest, BatchRemoveHttpReturnsPerKeyResults) {
    const auto client_id = generate_uuid();
    ReplicateConfig config;
    for (const std::string key :
         {"batch-remove-deletable", "batch-remove-leased"}) {
        ASSERT_TRUE(
            service_->PutStart(client_id, key, 1024, config).has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, ObjectMeta{key, std::nullopt},
                                 ReplicaType::MEMORY)
                        .has_value());
    }
    ASSERT_TRUE(service_->GetReplicaList("batch-remove-leased").has_value());

    const auto response = HttpPostJson(
        "/api/v1/batch_remove?force=true",
        R"({"keys":["batch-remove-missing","batch-remove-deletable","batch-remove-leased"]})");
    ASSERT_EQ(response.http_status, 200);
    EXPECT_EQ(
        response.body,
        R"({"results":[{"key":"batch-remove-missing","error_code":-704},{"key":"batch-remove-deletable","error_code":0},{"key":"batch-remove-leased","error_code":-706}]})");
    EXPECT_FALSE(service_->ExistKey("batch-remove-deletable").value());
    EXPECT_TRUE(service_->ExistKey("batch-remove-leased").value());
}

TEST_F(MasterAdminServerWithServiceTest,
       BatchRemoveHttpRejectsInvalidRequests) {
    for (const auto* body :
         {"not-json", "{}", R"({"keys":[]})",
          R"({"tenant_id":"_reserved","keys":["admin_test_key"]})",
          R"({"keys":["admin_test_key"]} {})"}) {
        EXPECT_EQ(HttpPostJson("/api/v1/batch_remove", body).http_status, 400)
            << body;
    }

    std::string oversized = R"({"keys":["admin_test_key")";
    for (size_t i = 0; i < 4096; ++i) {
        oversized += R"(,"extra")";
    }
    oversized += "]}";
    EXPECT_EQ(HttpPostJson("/api/v1/batch_remove", oversized).http_status, 400);
    EXPECT_TRUE(service_->ExistKey(kDefaultKey).value());
}

TEST_F(MasterAdminServerWithServiceTest, GetAllKeysReturnsKeys) {
    auto resp = HttpGet("/get_all_keys");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find(kDefaultKey), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest, GetAllKeysExcludesRemovedKey) {
    // Use a unique key so removal doesn't affect other tests.
    const std::string key = "ephemeral_empty_test_key";
    UUID client_id = generate_uuid();
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto ps = service_->PutStart(client_id, key, 1024, cfg);
    if (ps.has_value()) {
        (void)service_->PutEnd(client_id, ObjectMeta{key, std::nullopt},
                               ReplicaType::MEMORY);
    }
    (void)service_->Remove(key, "default");

    auto resp = HttpGet("/get_all_keys");
    EXPECT_EQ(resp.http_status, 200);
    // The default key is still present; only the ephemeral key was removed.
    EXPECT_NE(resp.body.find(kDefaultKey), std::string::npos);
    EXPECT_EQ(resp.body.find(key), std::string::npos);
}

// -----------------------------------------------------------------------
// GET /query_key
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, QueryKeyReturnsDataForExistingKey) {
    auto resp = HttpGet("/query_key?key=" + std::string(kDefaultKey));
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"buffer_address_\""), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest, QueryKeyDoesNotIncrementReadMetrics) {
    auto read_counter = [](const std::string& name) -> int64_t {
        EnsureMasterMetricsRegistered();
        std::istringstream metrics(
            store::metrics::Registry::Default().SerializePrometheusText());
        std::string line;
        while (std::getline(metrics, line)) {
            if (line.starts_with(name + " ")) {
                return std::stoll(line.substr(name.size() + 1));
            }
        }
        ADD_FAILURE() << "Missing metric: " << name;
        return -1;
    };
    const int64_t total_before = read_counter("total_get_nums_");
    const int64_t valid_before = read_counter("valid_get_nums_");

    auto resp = HttpGet("/query_key?key=" + std::string(kDefaultKey));
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"buffer_address_\""), std::string::npos);
    EXPECT_EQ(read_counter("total_get_nums_"), total_before);
    EXPECT_EQ(read_counter("valid_get_nums_"), valid_before);
}

TEST_F(MasterAdminServerWithServiceTest, QueryKeyReturns404ForNonexistentKey) {
    auto resp = HttpGet("/query_key?key=nonexistent_key_xyz");
    EXPECT_EQ(resp.http_status, 404);
}

TEST_F(MasterAdminServerWithServiceTest, QueryKeyWithoutKeyParamReturns404) {
    auto resp = HttpGet("/query_key");
    EXPECT_EQ(resp.http_status, 404);
}

// -----------------------------------------------------------------------
// GET /query_segment
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest,
       QuerySegmentReturnsDataForExistingSegment) {
    auto resp = HttpGet("/query_segment?segment=" + segment_.name);
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find(segment_.name), std::string::npos);
    EXPECT_NE(resp.body.find("Used(bytes)"), std::string::npos);
    EXPECT_NE(resp.body.find("Capacity(bytes)"), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest,
       QuerySegmentReturns500ForNonexistentSegment) {
    auto resp = HttpGet("/query_segment?segment=nonexistent_seg");
    EXPECT_EQ(resp.http_status, 500);
}

// -----------------------------------------------------------------------
// GET /get_all_segments
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, GetAllSegmentsReturnsSegments) {
    auto resp = HttpGet("/get_all_segments");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find(segment_.name), std::string::npos);
}

// -----------------------------------------------------------------------
// GET /get_segments_detail
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, GetSegmentsDetailReturnsDetailedInfo) {
    auto resp = HttpGet("/get_segments_detail");
    ASSERT_EQ(resp.http_status, 200);

    HttpSegmentsDetailResponse parsed;
    struct_json::from_json(parsed, resp.body);
    EXPECT_GT(parsed.total_segments, 0u);
    EXPECT_NE(resp.body.find(segment_.name), std::string::npos);
    EXPECT_NE(resp.body.find("\"allocator_used_bytes\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"allocator_capacity_bytes\""),
              std::string::npos);
}

// -----------------------------------------------------------------------
// POST /api/v1/drain_jobs
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest,
       CreateDrainJobSucceedsWithValidRequest) {
    // Use a unique segment so subsequent drain tests are not blocked.
    std::string seg = "drain_create_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0x600000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());

    std::string body = R"({"segments":[")" + seg + R"("]})";
    auto resp = HttpPostJson("/api/v1/drain_jobs", body);
    EXPECT_EQ(resp.http_status, 200);

    HttpCreateDrainJobResponse parsed;
    struct_json::from_json(parsed, resp.body);
    EXPECT_TRUE(parsed.success);
    EXPECT_FALSE(parsed.job_id.empty());
    EXPECT_EQ(parsed.status, "CREATED");
}

TEST_F(MasterAdminServerWithServiceTest, CreateDrainJobFailsWithInvalidJson) {
    auto resp = HttpPostJson("/api/v1/drain_jobs", "not json");
    ASSERT_EQ(resp.http_status, 400);

    HttpErrorResponse parsed;
    struct_json::from_json(parsed, resp.body);
    EXPECT_FALSE(parsed.success);
}

TEST_F(MasterAdminServerWithServiceTest, CreateDrainJobFailsWithEmptyBody) {
    auto resp = HttpPostJson("/api/v1/drain_jobs", "{}");
    EXPECT_EQ(resp.http_status, 400);
}

// -----------------------------------------------------------------------
// GET /api/v1/drain_jobs/query
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, QueryDrainJobReturnsCreatedJob) {
    std::string seg = "drain_query_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0x700000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());

    std::string body = R"({"segments":[")" + seg + R"("]})";
    auto create_resp = HttpPostJson("/api/v1/drain_jobs", body);
    ASSERT_EQ(create_resp.http_status, 200);

    HttpCreateDrainJobResponse create_parsed;
    struct_json::from_json(create_parsed, create_resp.body);
    ASSERT_FALSE(create_parsed.job_id.empty());

    auto query_resp =
        HttpGet("/api/v1/drain_jobs/query?job_id=" + create_parsed.job_id);
    EXPECT_EQ(query_resp.http_status, 200);

    HttpQueryDrainJobResponse query_parsed;
    struct_json::from_json(query_parsed, query_resp.body);
    EXPECT_TRUE(query_parsed.success);
    EXPECT_EQ(query_parsed.job_id, create_parsed.job_id);
}

TEST_F(MasterAdminServerWithServiceTest, QueryDrainJobFailsWithInvalidJobId) {
    auto resp = HttpGet("/api/v1/drain_jobs/query?job_id=not-a-uuid");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest, QueryDrainJobFailsWithMissingJobId) {
    auto resp = HttpGet("/api/v1/drain_jobs/query");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest, QueryDrainJobFailsForNonexistentJob) {
    auto resp = HttpGet("/api/v1/drain_jobs/query?job_id=" +
                        UuidToString(generate_uuid()));
    EXPECT_EQ(resp.http_status, 404);
}

// -----------------------------------------------------------------------
// POST /api/v1/drain_jobs/cancel
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest, CancelDrainJobSucceeds) {
    std::string seg = "drain_cancel_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0x800000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());

    std::string body = R"({"segments":[")" + seg + R"("]})";
    auto create_resp = HttpPostJson("/api/v1/drain_jobs", body);
    EXPECT_EQ(create_resp.http_status, 200);

    HttpCreateDrainJobResponse create_parsed;
    struct_json::from_json(create_parsed, create_resp.body);
    ASSERT_FALSE(create_parsed.job_id.empty());

    auto cancel_resp = HttpPostJson(
        "/api/v1/drain_jobs/cancel?job_id=" + create_parsed.job_id, "");
    EXPECT_EQ(cancel_resp.http_status, 200);

    HttpCancelDrainJobResponse cancel_parsed;
    struct_json::from_json(cancel_parsed, cancel_resp.body);
    EXPECT_TRUE(cancel_parsed.success);
    EXPECT_EQ(cancel_parsed.job_id, create_parsed.job_id);
    EXPECT_EQ(cancel_parsed.status, "CANCELED");
}

TEST_F(MasterAdminServerTest, CancelDrainJobReportsInFlightStatus) {
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.enable_metric_reporting = false;
    config.client_active_ttl_sec = 3600;
    auto service = std::make_shared<WrappedMasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    const UUID source_client = generate_uuid();
    Segment source;
    source.id = generate_uuid();
    source.name = "admin_cancel_source";
    source.te_endpoint = source.name;
    source.base = 0x300000000;
    source.size = 8 * 1024 * 1024;
    Segment target;
    target.id = generate_uuid();
    target.name = "admin_cancel_target";
    target.te_endpoint = target.name;
    target.base = 0x400000000;
    target.size = 8 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(source, source_client));
    ASSERT_TRUE(service->MountSegment(target, generate_uuid()));
    ReplicateConfig replica_config;
    replica_config.replica_num = 1;
    replica_config.preferred_segments = {source.name};
    ASSERT_TRUE(service->PutStart(source_client, "admin_cancel_key", 1024,
                                  replica_config));
    ASSERT_TRUE(service->PutEnd(source_client,
                                ObjectMeta{"admin_cancel_key", std::nullopt},
                                ReplicaType::MEMORY));

    CreateDrainJobRequest request;
    request.segments = {source.name};
    request.target_segments = {target.name};
    request.max_concurrency = 1;
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    std::vector<TaskAssignment> assignments;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (assignments.empty() && std::chrono::steady_clock::now() < deadline) {
        auto fetched = service->FetchTasks(source_client, 1);
        ASSERT_TRUE(fetched);
        assignments = std::move(*fetched);
        if (assignments.empty()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_EQ(assignments.size(), 1u);

    const int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);
    auto response = HttpPostJson(
        port, "/api/v1/drain_jobs/cancel?job_id=" + UuidToString(*job_id), "");
    ASSERT_EQ(response.http_status, 200);
    HttpCancelDrainJobResponse parsed;
    struct_json::from_json(parsed, response.body);
    EXPECT_TRUE(parsed.success);
    EXPECT_EQ(parsed.status, "CANCELING");

    TaskCompleteRequest completion;
    completion.id = assignments.front().id;
    completion.status = TaskStatus::CANCELED;
    ASSERT_TRUE(service->MarkTaskToComplete(source_client, completion));
    admin.Stop();
}

TEST_F(MasterAdminServerWithServiceTest, CancelDrainJobFailsWithInvalidJobId) {
    auto resp = HttpPostJson("/api/v1/drain_jobs/cancel?job_id=not-a-uuid", "");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest, CancelDrainJobFailsWithMissingJobId) {
    auto resp = HttpPostJson("/api/v1/drain_jobs/cancel", "");
    EXPECT_EQ(resp.http_status, 400);
}

// -----------------------------------------------------------------------
// GET /api/v1/segments/status
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest,
       SegmentStatusReturnsDataForExistingSegment) {
    auto resp = HttpGet("/api/v1/segments/status?segment=" + segment_.name);
    EXPECT_EQ(resp.http_status, 200);

    HttpSegmentStatusResponse parsed;
    struct_json::from_json(parsed, resp.body);
    EXPECT_TRUE(parsed.success);
    EXPECT_EQ(parsed.segment, segment_.name);
    EXPECT_FALSE(parsed.status_name.empty());
}

TEST_F(MasterAdminServerWithServiceTest, SegmentStatusFailsWithMissingSegment) {
    auto resp = HttpGet("/api/v1/segments/status");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest,
       SegmentStatusReturnsErrorForNonexistentSegment) {
    auto resp = HttpGet("/api/v1/segments/status?segment=no_such_segment");
    EXPECT_EQ(resp.http_status, 404);
}

// -----------------------------------------------------------------------
// PUT /api/v1/segments/status
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest,
       SetSegmentStatusSwitchesBetweenOkAndDraining) {
    std::string seg = "set_status_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0xB00000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());
    const std::string path = "/api/v1/segments/status?segment=" + seg;

    for (const std::string target : {"DRAINING", "DRAINING", "OK"}) {
        auto put_resp = HttpPutJson(path, R"({"status":")" + target + R"("})");
        ASSERT_EQ(put_resp.http_status, 200);
        HttpSegmentStatusResponse put_parsed;
        struct_json::from_json(put_parsed, put_resp.body);
        EXPECT_TRUE(put_parsed.success);
        EXPECT_EQ(put_parsed.segment, seg);
        EXPECT_EQ(put_parsed.status_name, target);

        auto get_resp = HttpGet(path);
        ASSERT_EQ(get_resp.http_status, 200);
        HttpSegmentStatusResponse get_parsed;
        struct_json::from_json(get_parsed, get_resp.body);
        EXPECT_EQ(get_parsed.status_name, target);
    }
}

TEST_F(MasterAdminServerWithServiceTest,
       SetSegmentStatusRejectsInvalidRequests) {
    const std::string path = "/api/v1/segments/status?segment=" + segment_.name;
    EXPECT_EQ(HttpPutJson(path, R"({"status":"DRAINED"})").http_status, 400);
    EXPECT_EQ(HttpPutJson(path, R"({"status":"UNMOUNTING"})").http_status, 400);
    EXPECT_EQ(HttpPutJson(path, "{}").http_status, 400);
    EXPECT_EQ(HttpPutJson(path, "not json").http_status, 400);
    EXPECT_EQ(HttpPutJson("/api/v1/segments/status", R"({"status":"DRAINING"})")
                  .http_status,
              400);

    auto get_resp = HttpGet(path);
    ASSERT_EQ(get_resp.http_status, 200);
    HttpSegmentStatusResponse parsed;
    struct_json::from_json(parsed, get_resp.body);
    EXPECT_EQ(parsed.status_name, "OK");
}

TEST_F(MasterAdminServerWithServiceTest,
       SetSegmentStatusReturns404ForNonexistentSegment) {
    auto resp = HttpPutJson("/api/v1/segments/status?segment=no_such_segment",
                            R"({"status":"DRAINING"})");
    EXPECT_EQ(resp.http_status, 404);
}

TEST_F(MasterAdminServerWithServiceTest,
       SetSegmentStatusReturns409ForSegmentUnderDrainJob) {
    std::string seg = "set_status_drain_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0xC00000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());

    auto create_resp = HttpPostJson("/api/v1/drain_jobs",
                                    R"({"segments":[")" + seg + R"("]})");
    ASSERT_EQ(create_resp.http_status, 200);

    auto resp = HttpPutJson("/api/v1/segments/status?segment=" + seg,
                            R"({"status":"OK"})");
    EXPECT_EQ(resp.http_status, 409);
}

// -----------------------------------------------------------------------
// GET /batch_query_keys
// -----------------------------------------------------------------------

TEST_F(MasterAdminServerWithServiceTest,
       BatchQueryKeysWithNoKeysParamReturns400) {
    auto resp = HttpGet("/batch_query_keys");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest,
       BatchQueryKeysWithEmptyKeysParamReturns400) {
    auto resp = HttpGet("/batch_query_keys?keys=");
    EXPECT_EQ(resp.http_status, 400);
}

TEST_F(MasterAdminServerWithServiceTest,
       BatchQueryKeysReturnsDataForExistingKey) {
    auto resp = HttpGet("/batch_query_keys?keys=" + std::string(kDefaultKey));
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"success\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("\"data\":{"), std::string::npos);
    EXPECT_NE(resp.body.find(kDefaultKey), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest,
       BatchQueryKeysReturnsErrorForNonexistentKey) {
    auto resp = HttpGet("/batch_query_keys?keys=nonexistent_key");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"success\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("\"ok\":false"), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest, BatchQueryKeysMultipleKeys) {
    UUID client_id = generate_uuid();
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto ps = service_->PutStart(client_id, "second_key", 512, cfg);
    if (ps.has_value()) {
        (void)service_->PutEnd(client_id,
                               ObjectMeta{"second_key", std::nullopt},
                               ReplicaType::MEMORY);
    }

    auto resp = HttpGet("/batch_query_keys?keys=" + std::string(kDefaultKey) +
                        ",second_key");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find(kDefaultKey), std::string::npos);
    EXPECT_NE(resp.body.find("second_key"), std::string::npos);

    (void)service_->Remove("second_key", "default");
}

TEST_F(MasterAdminServerWithServiceTest,
       BatchQueryKeysWithExistingAndNonexistentKeys) {
    auto resp = HttpGet("/batch_query_keys?keys=" + std::string(kDefaultKey) +
                        ",nonexistent");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"success\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("\"ok\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("\"ok\":false"), std::string::npos);
}

TEST_F(MasterAdminServerWithServiceTest, DrainJobFullLifecycle) {
    std::string seg = "drain_lifecycle_seg_" + UuidToString(generate_uuid());
    Segment s;
    s.id = generate_uuid();
    s.name = seg;
    s.base = 0x900000000;
    s.size = 4 * 1024 * 1024;
    (void)service_->MountSegment(s, generate_uuid());

    std::string body = R"({"segments":[")" + seg + R"("]})";
    auto create_resp = HttpPostJson("/api/v1/drain_jobs", body);
    ASSERT_EQ(create_resp.http_status, 200);
    HttpCreateDrainJobResponse create_parsed;
    struct_json::from_json(create_parsed, create_resp.body);
    ASSERT_TRUE(create_parsed.success);
    std::string job_id = create_parsed.job_id;

    auto query_resp = HttpGet("/api/v1/drain_jobs/query?job_id=" + job_id);
    EXPECT_EQ(query_resp.http_status, 200);
    HttpQueryDrainJobResponse query_parsed;
    struct_json::from_json(query_parsed, query_resp.body);
    EXPECT_TRUE(query_parsed.success);
    EXPECT_EQ(query_parsed.job_id, job_id);

    auto cancel_resp =
        HttpPostJson("/api/v1/drain_jobs/cancel?job_id=" + job_id, "");
    EXPECT_EQ(cancel_resp.http_status, 200);
    HttpCancelDrainJobResponse cancel_parsed;
    struct_json::from_json(cancel_parsed, cancel_resp.body);
    EXPECT_TRUE(cancel_parsed.success);
    EXPECT_EQ(cancel_parsed.job_id, job_id);
    EXPECT_EQ(cancel_parsed.status, "CANCELED");

    query_resp = HttpGet("/api/v1/drain_jobs/query?job_id=" + job_id);
    EXPECT_EQ(query_resp.http_status, 200);
    struct_json::from_json(query_parsed, query_resp.body);
    EXPECT_TRUE(query_parsed.success);
}

// =========================================================================
// Destructive / isolated tests that must run on their own server instance.
// =========================================================================

TEST_F(MasterAdminServerTest, ServiceUnavailableAfterDelegateCleared) {
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(resp.http_status, 200);

    admin.SetServiceDelegate(nullptr);

    resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(resp.http_status, 503);
    EXPECT_NE(resp.body.find("service plane is not active"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, ServiceUnavailableAfterSetServiceAvailableFalse) {
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(resp.http_status, 200);

    admin.SetServiceAvailable(false);

    resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(resp.http_status, 503);

    admin.SetServiceAvailable(true);
    resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(resp.http_status, 200);

    admin.Stop();
}

TEST_F(MasterAdminServerTest, MultipleSegmentsAndKeys) {
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    UUID client_id = generate_uuid();

    Segment seg1;
    seg1.id = generate_uuid();
    seg1.name = "seg_alpha";
    seg1.base = 0x400000000;
    seg1.size = 8 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(seg1, client_id).has_value());

    Segment seg2;
    seg2.id = generate_uuid();
    seg2.name = "seg_beta";
    seg2.base = 0x500000000;
    seg2.size = 4 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(seg2, client_id).has_value());

    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto ps1 = service->PutStart(client_id, "key_one", 1024, cfg);
    if (ps1.has_value()) {
        (void)service->PutEnd(client_id, ObjectMeta{"key_one", std::nullopt},
                              ReplicaType::MEMORY);
    }
    auto ps2 = service->PutStart(client_id, "key_two", 2048, cfg);
    if (ps2.has_value()) {
        (void)service->PutEnd(client_id, ObjectMeta{"key_two", std::nullopt},
                              ReplicaType::MEMORY);
    }

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto seg_resp = HttpGet(port, "/get_all_segments");
    EXPECT_EQ(seg_resp.http_status, 200);
    EXPECT_NE(seg_resp.body.find("seg_alpha"), std::string::npos);
    EXPECT_NE(seg_resp.body.find("seg_beta"), std::string::npos);

    auto keys_resp = HttpGet(port, "/get_all_keys");
    EXPECT_EQ(keys_resp.http_status, 200);
    EXPECT_NE(keys_resp.body.find("key_one"), std::string::npos);
    EXPECT_NE(keys_resp.body.find("key_two"), std::string::npos);

    auto q1 = HttpGet(port, "/query_segment?segment=seg_alpha");
    EXPECT_EQ(q1.http_status, 200);
    EXPECT_NE(q1.body.find("seg_alpha"), std::string::npos);

    auto q2 = HttpGet(port, "/query_segment?segment=seg_beta");
    EXPECT_EQ(q2.http_status, 200);
    EXPECT_NE(q2.body.find("seg_beta"), std::string::npos);

    auto s1 = HttpGet(port, "/api/v1/segments/status?segment=seg_alpha");
    EXPECT_EQ(s1.http_status, 200);
    HttpSegmentStatusResponse parsed1;
    struct_json::from_json(parsed1, s1.body);
    EXPECT_TRUE(parsed1.success);
    EXPECT_EQ(parsed1.segment, "seg_alpha");

    auto s2 = HttpGet(port, "/api/v1/segments/status?segment=seg_beta");
    EXPECT_EQ(s2.http_status, 200);
    HttpSegmentStatusResponse parsed2;
    struct_json::from_json(parsed2, s2.body);
    EXPECT_TRUE(parsed2.success);
    EXPECT_EQ(parsed2.segment, "seg_beta");

    auto detail_resp = HttpGet(port, "/get_segments_detail");
    EXPECT_EQ(detail_resp.http_status, 200);
    HttpSegmentsDetailResponse detail_parsed;
    struct_json::from_json(detail_parsed, detail_resp.body);
    EXPECT_EQ(detail_parsed.total_segments, 2u);

    auto batch_resp = HttpGet(port, "/batch_query_keys?keys=key_one,key_two");
    EXPECT_EQ(batch_resp.http_status, 200);
    EXPECT_NE(batch_resp.body.find("key_one"), std::string::npos);
    EXPECT_NE(batch_resp.body.find("key_two"), std::string::npos);

    admin.Stop();
}

// /batch_query_keys returns replica metadata for disk-based keys via the
// optional disk_values/local_disk_values/nof_values fields, while the existing
// values field stays present (empty array) for backward compatibility.
TEST_F(MasterAdminServerTest, BatchQueryKeysReturnsLocalDiskReplicaInfo) {
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    svc_config.enable_offload = true;  // required to mount local-disk segments
    auto service = std::make_shared<WrappedMasterService>(svc_config);

    UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "ld_segment";
    segment.base = 0x600000000;
    segment.size = 8 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    const std::string endpoint = "127.0.0.1:9999";
    ASSERT_TRUE(
        service->MountLocalDiskSegment(client_id, true, endpoint).has_value());

    const std::string key = "ld_only_key";
    StorageObjectMetadata sm;
    sm.bucket_id = 0;
    sm.offset = 0;
    sm.key_size = static_cast<int64_t>(key.size());
    sm.data_size = 2048;
    sm.transport_endpoint = endpoint;
    OffloadTaskItem task{.tenant_id = "default", .key = key, .size = 2048};
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(client_id, {task}, {sm}).has_value());

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    auto resp = HttpGet(port, "/batch_query_keys?keys=" + key);
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_NE(resp.body.find("\"success\":true"), std::string::npos);
    EXPECT_NE(resp.body.find("local_disk_values"), std::string::npos);
    EXPECT_NE(resp.body.find(endpoint), std::string::npos);
    // Backward compat: a disk-only key still reports an (empty) values array.
    EXPECT_NE(resp.body.find("\"values\":[]"), std::string::npos);

    admin.Stop();
}

TEST_F(MasterAdminServerTest,
       RuntimeStateProviderPullsDynamicStateAndClearsOnOverrideOrStop) {
    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());

    std::atomic<ha::MasterRuntimeState> dynamic_state{
        ha::MasterRuntimeState::kStandby};
    std::atomic<int> provider_calls{0};
    admin.SetRuntimeState(ha::MasterRuntimeState::kStarting);
    admin.SetRuntimeStateProvider([&] {
        provider_calls.fetch_add(1, std::memory_order_relaxed);
        return dynamic_state.load(std::memory_order_acquire);
    });

    auto resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "standby");

    dynamic_state.store(ha::MasterRuntimeState::kRecovering,
                        std::memory_order_release);
    resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "recovering");
    EXPECT_GE(provider_calls.load(std::memory_order_relaxed), 2);

    // Explicit SetRuntimeState clears the provider and returns the static
    // state.
    const int calls_before_override =
        provider_calls.load(std::memory_order_relaxed);
    admin.SetRuntimeState(ha::MasterRuntimeState::kCandidate);
    resp = HttpGet(port, "/ha_status");
    EXPECT_EQ(resp.http_status, 200);
    EXPECT_EQ(resp.body, "candidate");
    EXPECT_EQ(calls_before_override,
              provider_calls.load(std::memory_order_relaxed));

    // Re-registering a provider and calling Stop() clears it cleanly.
    auto canary = std::make_shared<int>(42);
    std::weak_ptr<int> weak_canary = canary;
    admin.SetRuntimeStateProvider([canary = std::move(canary)] {
        (void)canary;
        return ha::MasterRuntimeState::kStandby;
    });
    EXPECT_FALSE(weak_canary.expired());
    admin.Stop();
    EXPECT_TRUE(weak_canary.expired());
}

TEST_F(MasterAdminServerTest,
       StepDownWaitsForInFlightAdminRequestBeforeStoppingService) {
    DfsAdminEnvironment dfs_env(true);
    WrappedMasterServiceConfig svc_config;
    svc_config.default_kv_lease_ttl = 5000;
    svc_config.enable_metric_reporting = false;
    auto service = std::make_shared<WrappedMasterService>(svc_config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    ASSERT_EQ(MasterService::LifecycleState::kRunning,
              service->GetLifecycleState());

    int port = getFreeTcpPort();
    MasterAdminServer admin(static_cast<uint16_t>(port), false);
    ASSERT_TRUE(admin.Start());
    admin.SetRuntimeState(ha::MasterRuntimeState::kServing);
    admin.SetServiceDelegate(service);
    admin.SetServiceAvailable(true);

    const std::string path = "/api/v1/dfs/shard_count";
    std::future<HttpResponse> first;
    std::future<HttpResponse> second;
    std::future<void> step_down;
    ScopedBlockingPoolHold hold;
    ASSERT_TRUE(hold.WaitUntilBlocked());

    auto expand = [&] {
        return HttpPutJson(port, path, R"({"shard_count":3})");
    };
    first = std::async(std::launch::async, expand);
    second = std::async(std::launch::async, expand);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (
        first.wait_for(std::chrono::seconds(0)) != std::future_status::ready &&
        second.wait_for(std::chrono::seconds(0)) != std::future_status::ready &&
        std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    const bool first_ready =
        first.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
    auto& rejected = first_ready ? first : second;
    auto& in_flight = first_ready ? second : first;
    ASSERT_EQ(rejected.wait_for(std::chrono::seconds(0)),
              std::future_status::ready);
    EXPECT_EQ(rejected.get().http_status, 409);

    // Stage 1 step-down: deactivate admin ingress, signal workers/journal, and
    // wait for already-admitted admin requests before calling Stop().
    admin.SetServiceAvailable(false);
    admin.SetServiceDelegate(nullptr);
    service->RequestStop();

    // New admin requests are immediately rejected after deactivation.
    EXPECT_EQ(HttpGet(port, "/kv_events/status").http_status, 503);
    EXPECT_EQ(
        HttpPostJson(port, "/api/v1/remove_all?force=true", "").http_status,
        503);

    std::atomic<bool> stop_entered{false};
    step_down = std::async(std::launch::async, [&] {
        admin.WaitForActiveServiceRequests();
        stop_entered.store(true, std::memory_order_release);
        service->Stop();
    });

    // While the in-flight request holds its lease, WaitForActiveServiceRequests
    // must block and Stop() must not have run.
    EXPECT_EQ(step_down.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    EXPECT_FALSE(stop_entered.load(std::memory_order_acquire));

    hold.Release();
    const auto response = in_flight.get();
    EXPECT_EQ(response.http_status, 200);
    EXPECT_EQ(step_down.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    EXPECT_TRUE(stop_entered.load(std::memory_order_acquire));
    EXPECT_FALSE(service->IsStarted());

    admin.Stop();
}

}  // namespace test
}  // namespace mooncake

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    ::testing::InitGoogleTest(&argc, argv);
    int result = RUN_ALL_TESTS();
    google::ShutdownGoogleLogging();
    return result;
}
