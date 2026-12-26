// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#ifdef MOONCAKE_TEST_TENT_COMPAT
#include "error.h"
#include "transfer_engine.h"
#endif
#include "tent/common/config.h"
#include "tent/rpc/rpc.h"
#include "tent/runtime/segment_registry.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transfer_engine.h"
#ifdef TENT_TEST_HTTP_METASTORE
#include "tent/metastore/http.h"
#endif

#ifndef _WIN32
#include <asio.hpp>
#include <ylt/coro_http/coro_http_server.hpp>

#include "http_body_limit.h"
#endif

namespace mooncake {
namespace tent {

namespace {

constexpr char kLoopbackHostname[] = "127.0.0.1";
constexpr char kInvalidHostname[] = "256.256.256.256";
constexpr char kSegmentName[] = "store-segment-A";
constexpr char kMetadataKeyPrefix[] = "mooncake/tent/";

class EnvVarGuard {
   public:
    EnvVarGuard(const char* name, const std::string& value)
        : EnvVarGuard(name, value.c_str()) {}

    EnvVarGuard(const char* name, const char* value) : name_(name) {
        const char* old = std::getenv(name);
        if (old) {
            old_value_ = old;
            had_value_ = true;
        }
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~EnvVarGuard() {
        if (had_value_) {
            setenv(name_.c_str(), old_value_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::string old_value_;
    bool had_value_ = false;
};

class TempConfigFile {
   public:
    explicit TempConfigFile(const std::string& content) {
        auto unique_name =
            "tent-config-" +
            std::to_string(
                std::chrono::steady_clock::now().time_since_epoch().count()) +
            ".json";
        path_ = std::filesystem::temp_directory_path() / unique_name;
        std::ofstream ofs(path_);
        ofs << content;
    }

    ~TempConfigFile() {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    std::string path() const { return path_.string(); }

   private:
    std::filesystem::path path_;
};

void configureTcpOnlyTransports(Config& config) {
    config.set("transports/tcp/enable", true);
    config.set("transports/shm/enable", false);
    config.set("transports/rdma/enable", false);
    config.set("transports/io_uring/enable", false);
    config.set("transports/nvlink/enable", false);
    config.set("transports/mnnvl/enable", false);
    config.set("transports/gds/enable", false);
    config.set("transports/ascend_direct/enable", false);
}

std::string buildHttpMetadataEndpoint(uint16_t port) {
    return std::string("http://") + kLoopbackHostname + ":" +
           std::to_string(port) + "/metadata";
}

std::string buildMetadataKey(const std::string& segment_name) {
    return std::string(kMetadataKeyPrefix) + segment_name;
}

#ifndef _WIN32
std::error_code connectToLoopback(uint16_t port) {
    asio::io_context io_context;
    asio::ip::tcp::socket socket(io_context);
    std::error_code ec;
    socket.connect(
        asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), port), ec);
    return ec;
}

uint16_t reserveUnusedTcpPort() {
    asio::io_context io_context;
    asio::ip::tcp::acceptor acceptor(
        io_context,
        asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return acceptor.local_endpoint().port();
}

class TestHttpMetadataServer {
   public:
    explicit TestHttpMetadataServer(uint16_t port, bool reject_writes = false)
        : port_(port),
          reject_writes_(reject_writes),
          server_(std::make_unique<coro_http::coro_http_server>(1, port)) {
        // Copied onto each connection at accept time.
        server_->set_max_http_body_size(kMaxHttpBodyBytes);
        initServer();
    }

    ~TestHttpMetadataServer() { stop(); }

    bool start() {
        if (started_) {
            return running_;
        }

        server_->async_start();
        started_ = true;
        for (int attempt = 0; attempt < 50; ++attempt) {
            if (isReachable()) {
                running_ = true;
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }

        stop();
        return false;
    }

    void stop() {
        if (!started_) {
            return;
        }
        server_->stop();
        started_ = false;
        running_ = false;
    }

    void seed(const std::string& key, const std::string& value) {
        std::lock_guard<std::mutex> lock(store_mutex_);
        store_[key] = value;
    }

    size_t deleteRequests() const { return delete_requests_.load(); }

    uint16_t rejectedRpcPort() const { return rejected_rpc_port_.load(); }

    bool rejectedRpcWasReachable() const {
        return rejected_rpc_reachable_.load();
    }

    std::optional<std::string> getStoredValue(const std::string& key) const {
        std::lock_guard<std::mutex> lock(store_mutex_);
        auto it = store_.find(key);
        if (it == store_.end()) {
            return std::nullopt;
        }
        return it->second;
    }

    std::string lastPutExpectHeader() const {
        std::lock_guard<std::mutex> lock(store_mutex_);
        return last_put_expect_;
    }

   private:
    void initServer() {
        using namespace coro_http;

        server_->set_http_handler<GET>(
            "/health", [](coro_http_request&, coro_http_response& resp) {
                resp.set_status_and_content(status_type::ok, "OK");
            });

        server_->set_http_handler<GET>(
            "/metadata",
            [this](coro_http_request& req, coro_http_response& resp) {
                auto key = req.get_decode_query_value("key");
                if (key.empty()) {
                    resp.set_status_and_content(status_type::bad_request,
                                                "Missing key parameter");
                    return;
                }

                std::lock_guard<std::mutex> lock(store_mutex_);
                auto it = store_.find(key);
                if (it == store_.end()) {
                    resp.set_status_and_content(status_type::not_found,
                                                "metadata not found");
                    return;
                }

                resp.add_header("Content-Type", "application/json");
                resp.set_status_and_content(status_type::ok, it->second);
            });

        server_->set_http_handler<PUT>(
            "/metadata",
            [this](coro_http_request& req, coro_http_response& resp) {
                auto key = req.get_decode_query_value("key");
                if (key.empty()) {
                    resp.set_status_and_content(status_type::bad_request,
                                                "Missing key parameter");
                    return;
                }

                if (reject_writes_) {
                    const std::string address =
                        json::parse(req.get_body()).at("rpc_server_addr");
                    const auto port = static_cast<uint16_t>(
                        std::stoul(address.substr(address.rfind(':') + 1)));
                    rejected_rpc_reachable_ = !connectToLoopback(port);
                    rejected_rpc_port_ = port;
                    resp.set_status_and_content(
                        status_type::service_unavailable, "unavailable");
                    return;
                }
                std::lock_guard<std::mutex> lock(store_mutex_);
                store_[key] = std::string(req.get_body());
                last_put_expect_ = std::string(req.get_header_value("Expect"));
                resp.set_status_and_content(status_type::ok,
                                            "metadata updated");
            });

        server_->set_http_handler<coro_http::http_method::DEL>(
            "/metadata",
            [this](coro_http_request& req, coro_http_response& resp) {
                ++delete_requests_;
                auto key = req.get_decode_query_value("key");
                if (key.empty()) {
                    resp.set_status_and_content(status_type::bad_request,
                                                "Missing key parameter");
                    return;
                }

                std::lock_guard<std::mutex> lock(store_mutex_);
                auto it = store_.find(key);
                if (it == store_.end()) {
                    resp.set_status_and_content(status_type::not_found,
                                                "metadata not found");
                    return;
                }

                store_.erase(it);
                resp.set_status_and_content(status_type::ok,
                                            "metadata deleted");
            });
    }

    bool isReachable() const {
        asio::io_context io_context;
        asio::ip::tcp::socket socket(io_context);
        std::error_code ec;
        socket.connect(
            asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), port_),
            ec);
        return !ec;
    }

   private:
    uint16_t port_;
    bool reject_writes_;
    std::atomic<size_t> delete_requests_{0};
    std::atomic<uint16_t> rejected_rpc_port_{0};
    std::atomic<bool> rejected_rpc_reachable_{false};
    bool started_ = false;
    bool running_ = false;
    std::unique_ptr<coro_http::coro_http_server> server_;
    mutable std::mutex store_mutex_;
    std::unordered_map<std::string, std::string> store_;
    std::string last_put_expect_;
};
#ifdef TENT_TEST_HTTP_METASTORE
TEST(HttpMetaStoreTest, BufferedPutDoesNotRequest100Continue) {
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    HttpMetaStore store;
    ASSERT_TRUE(store.connect(buildHttpMetadataEndpoint(port)).ok());
    for (size_t size : {size_t{32}, size_t{2 * 1024 * 1024}}) {
        const std::string value(size, 'x');
        ASSERT_TRUE(store.set("buffered-put", value).ok());
        EXPECT_TRUE(server.lastPutExpectHeader().empty());
        std::string actual;
        ASSERT_TRUE(store.get("buffered-put", actual).ok());
        EXPECT_EQ(actual, value);
        EXPECT_TRUE(store.remove("buffered-put").ok());
    }
}
#endif

#endif

TEST(TransferEngineConfigOverrideTest, PartialOverridePreservesCallerSettings) {
    EnvVarGuard host("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);
    EnvVarGuard tcp("MC_FORCE_TCP", "1");
    EnvVarGuard threads("MC_BATCH_SUBMIT_THREADS", nullptr);
    EnvVarGuard minimum("MC_BATCH_SUBMIT_MIN_SIZE", nullptr);
    EnvVarGuard depth("MC_MAX_WR", nullptr);
    EnvVarGuard conf("MC_TENT_CONF", R"({"log_level":"warning"})");
    auto config = std::make_shared<Config>();
    config->set("batch_submit/threads", 2);
    config->set("batch_submit/min_descriptors", 4);
    config->set("transports/rdma/endpoint/max_qp_wr", 4096);
    config->set("metrics/enabled", false);
    TransferEngine engine(config);
    ASSERT_TRUE(engine.available());
    EXPECT_EQ(config->get("log_level", ""), "warning");
    EXPECT_EQ(config->get("transports/rdma/endpoint/max_qp_wr", 256), 4096);
    EXPECT_FALSE(config->get("metrics/enabled", true));
    EXPECT_TRUE(engine.isBatchSubmitEligible(4));
}

template <typename Key>
concept CanReport = requires(ConfigResolver& resolver, const Key& key) {
    resolver.record(key, nullptr);
};

TEST(TransferEngineConfigOverrideTest, KeyDeclarationsControlReportVisibility) {
    const auto& keys = TentConfigKeys::all();
    static_assert(CanReport<decltype(keys.metadata_type)>);
    static_assert(!CanReport<decltype(keys.metadata_servers)>);
    static_assert(!CanReport<decltype(keys.rdma_enable_notifications)>);

    std::unordered_map<std::string, bool> fields;
    for (const auto& field : keys.fields()) {
        EXPECT_TRUE(fields.emplace(field.path, field.reported).second)
            << field.path;
    }
    EXPECT_TRUE(fields.at(keys.metadata_type.path));
    EXPECT_FALSE(fields.at(keys.metadata_servers.path));
    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        const auto& key = keys.transportEnable(static_cast<TransportType>(i));
        EXPECT_TRUE(fields.at(key.path)) << key.path;
    }
}

TEST(TransferEngineConfigOverrideTest, ReportRedactsSensitiveValues) {
    const auto& keys = TentConfigKeys::all();
    auto check = [](const auto& key, const auto& value, const json& expected) {
        ConfigResolver resolver;
        resolver.observe(key, "caller_config", value);
        resolver.observe(key, "MC_TENT_CONF", json{{"token", "secret"}});
        resolver.select(key, "caller_config");
        resolver.resolve(key, value);
        resolver.record(key, value);
        const auto report = json::parse(resolver.freezeReport());
        ASSERT_EQ(report.at("settings").size(), 1u);
        const auto& entry = report.at("settings").front();
        EXPECT_EQ(entry.at("resolved"), expected);
        EXPECT_EQ(entry.at("effective"), expected);
        EXPECT_EQ(entry.at("history").at(1).at("value"), "<redacted>");
    };
    check(keys.local_segment_name, std::string("redis://host"), "<redacted>");
    check(keys.local_segment_name, std::string("user:pass@host"), "<redacted>");
    check(keys.rpc_server_hostname, std::string("[::1]"), "[::1]");
    check(keys.rpc_server_hostname, std::string("127.0.0.1"), "127.0.0.1");
    const std::vector<std::string> devices{"mlx5_0", "mlx5_1"};
    check(keys.rdma_whitelist, devices, devices);
    check(keys.rdma_whitelist,
          std::vector<std::string>{"mlx5_0", "token=secret"}, "<redacted>");
}

TEST(TransferEngineConfigOverrideTest,
     InvalidCallerMetadataUsesDeclaredDefault) {
    EnvVarGuard conf("MC_TENT_CONF", R"({"metadata_type":"http"})");
    Config config;
    config.set("metadata_type", 42);
    ConfigResolver resolver;
    ASSERT_TRUE(resolver.prepare(config).ok());
    const auto& key = TentConfigKeys::all().metadata_type;
    const auto value = resolver.get(config, key);
    EXPECT_EQ(value, "p2p");
    resolver.record(key, value);
    const auto report = json::parse(resolver.freezeReport());
    const auto& entry = report.at("settings").at("mooncake.tent.metadata_type");
    EXPECT_EQ(entry.at("source"), "native_default");
    EXPECT_EQ(entry.at("history").at(0).at("value"), 42);
    EXPECT_EQ(entry.at("history").at(1).at("value"), "http");
}

TEST(TransferEngineConfigOverrideTest, ReportDescribesInstalledComponents) {
    EnvVarGuard tcp("MC_FORCE_TCP", "1");
    EnvVarGuard conf("MC_TENT_CONF", R"({"batch_submit/min_descriptors":8})");
    EnvVarGuard threads("MC_BATCH_SUBMIT_THREADS", "bad");
    EnvVarGuard minimum("MC_BATCH_SUBMIT_MIN_SIZE", nullptr);
    auto config = std::make_shared<Config>();
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("batch_submit/threads", 2);
    config->set("batch_submit/min_descriptors", 4);
    config->set("transports/tcp/max_concurrent_tasks", 0);
    config->set("metrics/enabled", false);

    TransferEngine engine(config);
    ASSERT_TRUE(engine.available());
    std::string report;
    ASSERT_TRUE(engine.getConfigReportJson(report).ok());
    const auto settings = json::parse(report).at("settings");
    const auto& workers = settings.at("mooncake.tent.batch_submit.threads");
    EXPECT_EQ(workers.at("source"), "native_default");
    EXPECT_EQ(workers.at("effective"), 0);
    EXPECT_EQ(workers.at("history").at(1).at("value"), "bad");
    const auto& threshold =
        settings.at("mooncake.tent.batch_submit.min_descriptors");
    EXPECT_EQ(threshold.at("resolved"), 8);
    EXPECT_EQ(threshold.at("reason"), "inactive");
    EXPECT_EQ(settings.at("mooncake.tent.transports.tcp.enable").at("reason"),
              "transport_not_installed");

    const auto& segment = settings.at("mooncake.tent.submit_segment_size");
    EXPECT_EQ(segment.at("effective"), 1024);
    EXPECT_EQ(segment.at("source"), "native_default");

    config->set("enable_runtime_queue", true);
    config->set("submit_segment_size", 4);
    TransferEngineImpl direct(config);
    ASSERT_TRUE(direct.available());
    ASSERT_TRUE(direct.getConfigReportJson(report).ok());
    const auto direct_settings = json::parse(report).at("settings");
    const auto& inactive =
        direct_settings.at("mooncake.tent.submit_segment_size");
    EXPECT_EQ(inactive.at("resolved"), 4);
    EXPECT_TRUE(inactive.at("effective").is_null());
    EXPECT_EQ(inactive.at("reason"), "inactive");
    EXPECT_FALSE(
        direct_settings.contains("mooncake.tent.batch_submit.threads"));
    EXPECT_FALSE(
        direct_settings.contains("mooncake.tent.batch_submit.min_descriptors"));
}

TEST(TransferEngineConfigOverrideTest, ResolveAliasesBeforeSelectingSources) {
    EnvVarGuard tcp("MC_FORCE_TCP", nullptr);
    EnvVarGuard conf("MC_TENT_CONF",
                     R"({"metrics":null,"metrics/http_port":9300,
        "transports":{"tcp":{"enable":"bad"},
                      "rdma":{"endpoint":{"enable_notifications":true}}},
        "transports/tcp/enable":false})");
    auto config = std::make_shared<Config>();
    const char* caller =
        R"({"transports/rdma/endpoint/enable_notifications":false})";
    ASSERT_TRUE(config->load(caller).ok());
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("metrics/enabled", false);
    TransferEngineImpl engine(config);
    std::string report;
    ASSERT_TRUE(engine.getConfigReportJson(report).ok());
    const auto settings = json::parse(report).at("settings");
    EXPECT_FALSE(
        config->get("transports/rdma/endpoint/enable_notifications", true));
    const auto& enabled = settings.at("mooncake.tent.metrics.enabled");
    EXPECT_EQ(enabled.at("resolved"), false);
    EXPECT_EQ(enabled.at("source"), "caller_config");
    EXPECT_EQ(settings.at("mooncake.tent.metrics.http_port").at("resolved"),
              9300);
    const auto& transport = settings.at("mooncake.tent.transports.tcp.enable");
    EXPECT_EQ(transport.at("resolved"), true);
    EXPECT_EQ(transport.at("source"), "native_default");
}

TEST(TransferEngineConfigOverrideTest, BatchSubmitSettingsArePerEngine) {
    EnvVarGuard tcp("MC_FORCE_TCP", "1");
    EnvVarGuard host("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);
    EnvVarGuard conf("MC_TENT_CONF", nullptr);
    EnvVarGuard threads("MC_BATCH_SUBMIT_THREADS", nullptr);
    EnvVarGuard minimum("MC_BATCH_SUBMIT_MIN_SIZE", nullptr);
    TempConfigFile file(
        R"({"batch_submit":{"threads":2,"min_descriptors":4}})");

    TransferEngine first(file.path());
    ASSERT_TRUE(first.available());
    EXPECT_FALSE(first.isBatchSubmitEligible(3));
    EXPECT_TRUE(first.isBatchSubmitEligible(4));

    EnvVarGuard threshold("MC_BATCH_SUBMIT_MIN_SIZE", "8");
    TransferEngine second(file.path());
    ASSERT_TRUE(second.available());
    EXPECT_FALSE(second.isBatchSubmitEligible(7));
    EXPECT_TRUE(second.isBatchSubmitEligible(8));
    EXPECT_TRUE(first.isBatchSubmitEligible(4));

    EnvVarGuard invalid("MC_BATCH_SUBMIT_THREADS", "bad");
    TransferEngine disabled(file.path());
    ASSERT_TRUE(disabled.available());
    EXPECT_FALSE(disabled.isBatchSubmitEligible(8));
}

TEST(TransferEngineConfigOverrideTest,
     NullSharedConfigPreventsExplicitConstruction) {
    std::shared_ptr<Config> config;

    TransferEngine engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest,
     InvalidInlineConfigPreventsDefaultConstruction) {
    EnvVarGuard conf_guard("MC_TENT_CONF", "{");
    EnvVarGuard tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);

    // Valid fallback settings must not start discovery or an RPC server when
    // the requested configuration cannot be loaded.
    TransferEngineImpl engine;

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest,
     InvalidConfigFilePreventsExplicitConstruction) {
    TempConfigFile conf_file("{");
    EnvVarGuard conf_guard("MC_TENT_CONF", conf_file.path());
    EnvVarGuard tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);
    auto config = std::make_shared<Config>();
    config->set("rpc_server_hostname", kLoopbackHostname);
    configureTcpOnlyTransports(*config);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest,
     MissingConfigFilePreventsDefaultConstruction) {
    std::string missing_path;
    {
        TempConfigFile conf_file("{}");
        missing_path = conf_file.path();
    }
    ASSERT_FALSE(std::filesystem::exists(missing_path));
    EnvVarGuard conf_guard("MC_TENT_CONF", missing_path);
    EnvVarGuard tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);

    TransferEngineImpl engine;

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest,
     LegacyRdmaBindAddressEnvLoadsIntoTentConfig) {
    EnvVarGuard guard("MC_RDMA_BIND_ADDRESS", "10.0.0.2");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_EQ(config.get("transports/rdma/bind_address", ""), "10.0.0.2");
}

TEST(TransferEngineConfigOverrideTest,
     LegacyRdmaBindAddressEnvOverridesMcTentConf) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"rdma":{"bind_address":"10.0.0.1"}}})");
    EnvVarGuard bind_guard("MC_RDMA_BIND_ADDRESS", "10.0.0.2");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_EQ(config.get("transports/rdma/bind_address", ""), "10.0.0.2");
}

TEST(TransferEngineConfigOverrideTest, TentDocumentAppliesForcePolicy) {
    EnvVarGuard tcp("MC_FORCE_TCP", nullptr);
    EnvVarGuard conf("MC_TENT_CONF", R"({"transports/force_tcp":true,
        "transports":{"tcp":{"enable":false},"rdma":{"enable":true}}})");
    auto config = std::make_shared<Config>();
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("transports/tcp/enable", false);
    config->set("metrics/enabled", false);
    TransferEngine engine(config);
    ASSERT_TRUE(engine.available());
    EXPECT_TRUE(config->get("transports/tcp/enable", false));
    EXPECT_FALSE(config->get("transports/rdma/enable", true));
    std::string report;
    ASSERT_TRUE(engine.getConfigReportJson(report).ok());
    const auto settings = json::parse(report).at("settings");
    EXPECT_EQ(settings.at("mooncake.tent.transports.force_tcp").at("source"),
              "MC_TENT_CONF");
    const auto& enabled = settings.at("mooncake.tent.transports.tcp.enable");
    EXPECT_EQ(enabled.at("source"), "derived");
    EXPECT_EQ(enabled.at("effective"), true);
    EXPECT_EQ(enabled.at("history").at(1).at("source"), "caller_config");
    EXPECT_EQ(enabled.at("history").at(2).at("source"), "MC_TENT_CONF");
}

TEST(TransferEngineConfigOverrideTest, TentDocumentPrefersFabricToTcp) {
    EnvVarGuard tcp("MC_FORCE_TCP", nullptr);
    EnvVarGuard conf("MC_TENT_CONF", R"({"transports":{"force_tcp":true,
        "force_fabric":true,"fabric":{"enable":false},"shm":{"enable":true}}})");
    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());
    EXPECT_TRUE(config.get("transports/fabric/enable", false));
    EXPECT_FALSE(config.get("transports/shm/enable", true));
    EXPECT_FALSE(config.get("transports/force_tcp", true));
    EXPECT_FALSE(config.get("transports/tcp/enable", true));
}

TEST(TransferEngineConfigOverrideTest, LegacyForceTcpEnvOverridesTentConfig) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"tcp":{"enable":false},"rdma":{"enable":true},"hp_tcp":{"enable":true}}})");
    EnvVarGuard force_tcp_guard("MC_FORCE_TCP", "1");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_TRUE(config.get("transports/force_tcp", false));
    EXPECT_TRUE(config.get("transports/tcp/enable", false));
    EXPECT_FALSE(config.get("transports/rdma/enable", true));
    EXPECT_FALSE(config.get("transports/hp_tcp/enable", true));
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitForceTcpSurvivesMcTentConfThroughConstructor) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"force_fabric":true,"tcp":{"enable":false},"rdma":{"enable":false},"hp_tcp":{"enable":true},"mpcomm":{"enable":false},"io_uring":{"enable":false}},"metrics":{"enabled":false}})");

    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("local_segment_name", "force-tcp-explicit");
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", 0);
    ConfigHelper::forceTcp(*config);

    {
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        EXPECT_TRUE(config->get("transports/force_tcp", false));
        EXPECT_TRUE(config->get("transports/tcp/enable", false));
        EXPECT_FALSE(config->get("transports/rdma/enable", true));
        EXPECT_FALSE(config->get("transports/hp_tcp/enable", true));
    }
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitForceFabricSurvivesMcTentConfAndRequiresInstall) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"tcp":{"enable":true},"rdma":{"enable":true},"hp_tcp":{"enable":true},"shm":{"enable":true},"fabric":{"enable":false,"provider":"tcp","devices":["tcp0"]}},"metrics":{"enabled":false}})");
    EnvVarGuard force_tcp_guard("MC_FORCE_TCP", nullptr);
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);

    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("local_segment_name", "force-fabric-explicit");
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", 0);
    ConfigHelper::forceFabric(*config, "invalid-test-provider");
    const std::vector<std::string> devices{"efa0", "efa1"};
    config->set("transports/fabric/devices", devices);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_FALSE(config->get("transports/force_tcp", true));
    EXPECT_TRUE(config->get("transports/force_fabric", false));
    EXPECT_FALSE(config->get("transports/tcp/enable", true));
    EXPECT_FALSE(config->get("transports/rdma/enable", true));
    EXPECT_FALSE(config->get("transports/hp_tcp/enable", true));
    EXPECT_FALSE(config->get("transports/shm/enable", true));
    EXPECT_TRUE(config->get("transports/fabric/enable", false));
    EXPECT_EQ(config->get("transports/fabric/provider", ""),
              "invalid-test-provider");
    EXPECT_EQ(config->getArray<std::string>("transports/fabric/devices"),
              devices);
}

TEST(TransferEngineConfigOverrideTest,
     ForceTcpEnvOverridesExplicitForceFabric) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"tcp":{"enable":false},"rdma":{"enable":true}},"metrics":{"enabled":false}})");
    EnvVarGuard force_tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);

    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("local_segment_name", "force-fabric-tcp-override");
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", 0);
    ConfigHelper::forceFabric(*config, "invalid-test-provider");

    TransferEngineImpl engine(config);

    ASSERT_TRUE(engine.available());
    EXPECT_TRUE(config->get("transports/force_tcp", false));
    EXPECT_FALSE(config->get("transports/force_fabric", true));
}

TEST(TransferEngineConfigOverrideTest,
     ForceFabricWithoutProviderInheritsTentConfig) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"fabric":{"enable":false,"provider":"invalid-test-provider","devices":["tcp0"]}},"metrics":{"enabled":false}})");
    EnvVarGuard force_tcp_guard("MC_FORCE_TCP", nullptr);
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);

    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("local_segment_name", "force-fabric-inherited-provider");
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", 0);
    config->set("transports/force_fabric", true);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_TRUE(config->get("transports/force_fabric", false));
    EXPECT_EQ(config->get("transports/fabric/provider", ""),
              "invalid-test-provider");
    EXPECT_EQ(config->getArray<std::string>("transports/fabric/devices"),
              (std::vector<std::string>{"tcp0"}));
}

// MOONCAKE_LOCAL_HOSTNAME is the classic Transfer Engine + store env var that
// names the local host for RPC binding and segment identity. TENT must honor
// the same env so a single MOONCAKE_LOCAL_HOSTNAME works across both engines;
// otherwise TENT's auto-discovery can pick a container/CNI IP (e.g. 10.154.0.1)
// instead of the RDMA-network IP, breaking cross-node RDMA handshake.
TEST(TransferEngineConfigOverrideTest,
     LocalHostnameEnvLoadsIntoRpcServerHostname) {
    EnvVarGuard guard("MOONCAKE_LOCAL_HOSTNAME", "10.0.0.2");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_EQ(config.get("rpc_server_hostname", ""), "10.0.0.2");
}

TEST(TransferEngineConfigOverrideTest, LocalHostnameEnvOverridesMcTentConf) {
    EnvVarGuard conf_guard("MC_TENT_CONF",
                           R"({"rpc_server_hostname":"10.0.0.1"})");
    EnvVarGuard host_guard("MOONCAKE_LOCAL_HOSTNAME", "10.0.0.2");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    // Legacy env must override MC_TENT_CONF, same precedence as
    // MC_RDMA_BIND_ADDRESS (env wins so per-pod injection works).
    EXPECT_EQ(config.get("rpc_server_hostname", ""), "10.0.0.2");
}

TEST(TransferEngineConfigOverrideTest,
     LegacyRdmaSliceAffinityLogEnvLoadsIntoTentConfig) {
    EnvVarGuard guard("MC_LOG_RDMA_SLICE_AFFINITY", "true");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_TRUE(config.get("transports/rdma/log_slice_affinity", false));
}

TEST(TransferEngineConfigOverrideTest,
     LegacyRdmaDestDeviceAffinityEnvLoadsIntoTentConfig) {
    EnvVarGuard guard("MC_ENABLE_DEST_DEVICE_AFFINITY", "true");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_TRUE(config.get("transports/rdma/dest_device_affinity", false));
}

// "1" is how most MC_* switches are set; setFromString() would store it as an
// integer, which get(..., false) cannot read as a bool.
TEST(TransferEngineConfigOverrideTest, LegacyBoolEnvAcceptsNumericValues) {
    const std::pair<const char*, const char*> cases[] = {
        {"MC_DISABLE_GPU_DIRECT_RDMA",
         "transports/rdma/disable_gpu_direct_rdma"},
        {"MC_LOG_RDMA_SLICE_AFFINITY", "transports/rdma/log_slice_affinity"},
        {"MC_ENABLE_DEST_DEVICE_AFFINITY",
         "transports/rdma/dest_device_affinity"},
    };
    for (const auto& [env, key] : cases) {
        SCOPED_TRACE(env);
        {
            EnvVarGuard guard(env, "1");
            Config config;
            ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());
            EXPECT_TRUE(config.get(key, false));
        }
        {
            EnvVarGuard guard(env, "0");
            Config config;
            ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());
            EXPECT_FALSE(config.get(key, true));
        }
    }
}

TEST(TransferEngineConfigOverrideTest, InvalidConstructorFilePreventsStartup) {
    TempConfigFile file("{invalid-json");
    EnvVarGuard threads("MC_BATCH_SUBMIT_THREADS", "2");
    EnvVarGuard conf_guard("MC_TENT_CONF", "");
    EnvVarGuard tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);
    TransferEngine engine(file.path());
    EXPECT_FALSE(engine.available());
    EXPECT_FALSE(engine.isBatchSubmitEligible(SIZE_MAX));
    std::string report;
    EXPECT_FALSE(engine.getConfigReportJson(report).ok());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest, MissingConstructorFilePreventsStartup) {
    TempConfigFile file("{}");
    EnvVarGuard conf_guard("MC_TENT_CONF", "");
    EnvVarGuard tcp_guard("MC_FORCE_TCP", "1");
    EnvVarGuard hostname_guard("MOONCAKE_LOCAL_HOSTNAME", kLoopbackHostname);
    TransferEngine engine(file.path() + ".missing");
    EXPECT_FALSE(engine.available());
    EXPECT_EQ(engine.getRpcServerPort(), 0);
    EXPECT_EQ(engine.getLocalTopology(), nullptr);
}

TEST(TransferEngineConfigOverrideTest, FilterNicEnvLoadsRdmaWhitelist) {
    EnvVarGuard guard("MC_TE_FILTERS", "mlx5_0,mlx5_1");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    std::vector<std::string> expected{"mlx5_0", "mlx5_1"};
    EXPECT_EQ(config.getArray<std::string>("topology/rdma_whitelist"),
              expected);
}

TEST(TransferEngineConfigOverrideTest, FilterNicExcludeEnvLoadsRdmaBlacklist) {
    EnvVarGuard guard("MC_TE_FILTERS_EXCLUDE", "mlx5_2,mlx5_3");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    std::vector<std::string> expected{"mlx5_2", "mlx5_3"};
    EXPECT_EQ(config.getArray<std::string>("topology/rdma_blacklist"),
              expected);
}

TEST(TransferEngineConfigOverrideTest, FilterNicEnvTrimsWhitespaceAndEmpties) {
    // Spaces around names and a trailing comma must be tolerated.
    EnvVarGuard guard("MC_TE_FILTERS", " mlx5_0 , mlx5_1 ,");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    std::vector<std::string> expected{"mlx5_0", "mlx5_1"};
    EXPECT_EQ(config.getArray<std::string>("topology/rdma_whitelist"),
              expected);
}

TEST(TransferEngineConfigOverrideTest, FilterNicUnsetLeavesWhitelistEmpty) {
    // Not setting the env var must leave the default (discover all NICs).
    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_TRUE(
        config.getArray<std::string>("topology/rdma_whitelist").empty());
}

TEST(TransferEngineConfigOverrideTest, CustomTopoJsonEnvLoadsPath) {
    EnvVarGuard guard("MC_CUSTOM_TOPO_JSON",
                      "/tmp/mooncake-nic-priority-matrix.json");

    Config config;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(config).ok());

    EXPECT_EQ(config.get("topology/custom_json_path", ""),
              "/tmp/mooncake-nic-priority-matrix.json");
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitRdmaWhitelistOverridesLegacyFilterEnv) {
    EnvVarGuard guard("MC_TE_FILTERS", "mlx5_from_env_0,mlx5_from_env_1");

    auto config = std::make_shared<Config>();
    const std::vector<std::string> explicit_filter{"mlx5_requested"};
    config->set("topology/rdma_whitelist", explicit_filter);
    config->set("rpc_server_hostname", kInvalidHostname);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(config->getArray<std::string>("topology/rdma_whitelist"),
              explicit_filter);
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitRdmaNotificationSettingOverridesMcTentConf) {
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"transports":{"rdma":{"endpoint":{"enable_notifications":true}}}})");

    auto config = std::make_shared<Config>();
    config->set("transports/rdma/endpoint/enable_notifications", false);
    config->set("rpc_server_hostname", kInvalidHostname);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_FALSE(
        config->get("transports/rdma/endpoint/enable_notifications", true));
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitRdmaWhitelistOverridesMcTentConf) {
    TempConfigFile conf_file(R"({
        "topology": {
            "rdma_whitelist": ["mlx5_from_env_0", "mlx5_from_env_1"]
        }
    })");
    EnvVarGuard guard("MC_TENT_CONF", conf_file.path());

    auto config = std::make_shared<Config>();
    const std::vector<std::string> explicit_filter{"mlx5_requested"};
    config->set("topology/rdma_whitelist", explicit_filter);
    // Stop construction before platform probing; this test only needs the
    // constructor's config merge and remains hardware-independent.
    config->set("rpc_server_hostname", kInvalidHostname);

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(config->getArray<std::string>("topology/rdma_whitelist"),
              explicit_filter);
}

TEST(TransferEngineConfigOverrideTest,
     ExplicitMetadataOverridesDriveSuccessfulHttpInitialization) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    const auto live_port = reserveUnusedTcpPort();
    auto dead_port = reserveUnusedTcpPort();
    while (dead_port == live_port) {
        dead_port = reserveUnusedTcpPort();
    }
    TestHttpMetadataServer metadata_server(live_port);
    ASSERT_TRUE(metadata_server.start());

    const auto live_endpoint = buildHttpMetadataEndpoint(live_port);
    const auto dead_endpoint = buildHttpMetadataEndpoint(dead_port);
    // The HTTP server keeps this port occupied, so automatic RPC port
    // selection cannot legitimately choose the value from the file.
    TempConfigFile conf_file(
        "{\n"
        "  \"metadata_type\": \"p2p\",\n"
        "  \"metadata_servers\": \"" +
        dead_endpoint +
        "\",\n"
        "  \"rpc_server_hostname\": \"" +
        std::string(kLoopbackHostname) +
        "\",\n"
        "  \"rpc_server_port\": " +
        std::to_string(live_port) +
        ",\n"
        "  \"log_level\": \"warning\",\n"
        "  \"merge_requests\": false\n"
        "}");
    EnvVarGuard guard("MC_TENT_CONF", conf_file.path());

    const auto metadata_key = buildMetadataKey(kSegmentName);
    auto config = std::make_shared<Config>();
    config->set("metadata_type", "http");
    config->set("metadata_servers", live_endpoint);
    config->set("local_segment_name", kSegmentName);
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", "0");
    configureTcpOnlyTransports(*config);

    {
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        EXPECT_EQ(config->get("metadata_type", ""), "http");
        EXPECT_EQ(config->get("metadata_servers", ""), live_endpoint);
        EXPECT_EQ(config->get("local_segment_name", ""), kSegmentName);
        EXPECT_EQ(config->get("rpc_server_hostname", ""), kLoopbackHostname);
        EXPECT_EQ(config->get("rpc_server_port", ""), "0");
        EXPECT_EQ(engine.getSegmentName(), kSegmentName);
        EXPECT_EQ(engine.getRpcServerAddress(), kLoopbackHostname);
        EXPECT_NE(engine.getRpcServerPort(), 0);
        EXPECT_NE(engine.getRpcServerPort(), live_port);

        EXPECT_EQ(config->get("log_level", ""), "warning");
        EXPECT_FALSE(config->get("merge_requests", true));

        auto stored_metadata = metadata_server.getStoredValue(metadata_key);
        ASSERT_TRUE(stored_metadata.has_value());
        auto stored_desc = json::parse(*stored_metadata);
        EXPECT_EQ(stored_desc.at("name").get<std::string>(), kSegmentName);
    }

    EXPECT_FALSE(metadata_server.getStoredValue(metadata_key).has_value());
#endif
}

TEST(TransferEngineConfigOverrideTest,
     NestedCallerTransportLeafSurvivesMcTentConf) {
    TempConfigFile conf_file(R"({
        "metadata_type": "p2p",
        "metadata_servers": "127.0.0.1:2379",
        "rpc_server_hostname": "256.256.256.256",
        "rpc_server_port": 15014,
        "transports": {
            "ascend_direct": {
                "agent_mode": false,
                "fabric_mem": false,
                "transfer_timeout_ms": 1234
            }
        }
    })");
    EnvVarGuard guard("MC_TENT_CONF", conf_file.path());

    auto config = std::make_shared<Config>();
    config->set("local_segment_name", "store-segment-C");
    config->set("transports/ascend_direct/agent_mode", true);
    config->set("transports/ascend_direct/store_te_init", true);

    TransferEngineImpl engine(config);

    EXPECT_TRUE(config->get("transports/ascend_direct/agent_mode", false));
    EXPECT_TRUE(config->get("transports/ascend_direct/store_te_init", false));
    EXPECT_FALSE(config->get("transports/ascend_direct/fabric_mem", true));
    EXPECT_EQ(config->get("transports/ascend_direct/transfer_timeout_ms", 0),
              1234);
    EXPECT_EQ(config->get("local_segment_name", ""), "store-segment-C");
    EXPECT_EQ(config->get("metadata_type", ""), "p2p");
}

TEST(TransferEngineConfigOverrideTest,
     MissingExplicitKeysContinueUsingMcTentConfValuesThroughConstructor) {
    TempConfigFile conf_file(R"({
        "metadata_type": "p2p",
        "metadata_servers": "127.0.0.1:2379",
        "rpc_server_hostname": "256.256.256.256",
        "rpc_server_port": 15012
    })");
    EnvVarGuard guard("MC_TENT_CONF", conf_file.path());

    auto config = std::make_shared<Config>();
    config->set("local_segment_name", "store-segment-B");

    TransferEngineImpl engine(config);

    EXPECT_FALSE(engine.available());
    EXPECT_EQ(config->get("metadata_type", ""), "p2p");
    EXPECT_EQ(config->get("metadata_servers", ""), "127.0.0.1:2379");
    EXPECT_EQ(config->get("rpc_server_hostname", ""), kInvalidHostname);
    EXPECT_EQ(config->get("rpc_server_port", 0), 15012);
    EXPECT_EQ(config->get("local_segment_name", ""), "store-segment-B");
    EXPECT_EQ(engine.getRpcServerAddress(), kInvalidHostname);
    EXPECT_EQ(engine.getRpcServerPort(), 15012);
}

TEST(TransferEngineConfigOverrideTest,
     InvalidExplicitStringPortFailsInsteadOfSilentlyOverridingMcTentConfValue) {
    TempConfigFile conf_file(R"({
        "metadata_type": "p2p",
        "metadata_servers": "127.0.0.1:2379",
        "rpc_server_hostname": "127.0.0.1",
        "rpc_server_port": 15013
    })");
    EnvVarGuard guard("MC_TENT_CONF", conf_file.path());

    for (const auto& invalid_port :
         {std::string("70000"), std::string("abc")}) {
        SCOPED_TRACE(invalid_port);
        auto config = std::make_shared<Config>();
        config->set("rpc_server_hostname", kLoopbackHostname);
        config->set("rpc_server_port", invalid_port);

        TransferEngineImpl engine(config);

        EXPECT_FALSE(engine.available());
        EXPECT_EQ(config->get("rpc_server_port", ""), invalid_port);
        EXPECT_EQ(engine.getRpcServerPort(), 0);
    }
}

#ifdef MOONCAKE_TEST_TENT_COMPAT
TEST(TransferEngineConfigOverrideTest,
     SameNameReinitializationKeepsReplacementMetadata) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    EnvVarGuard tent_guard("MC_USE_TENT", "1");
    EnvVarGuard tev1_guard("MC_USE_TEV1", "0");
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"rpc_server_hostname":"127.0.0.1","rpc_server_port":0})");
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    const auto endpoint = buildHttpMetadataEndpoint(port);
    const auto key = buildMetadataKey(kSegmentName);

    mooncake::TransferEngine engine(false);
    ASSERT_TRUE(engine.isUsingTent());
    ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
    std::weak_ptr<mooncake::tent::TransferEngine> old_engine =
        engine.getTentEngine();
    ASSERT_TRUE(server.getStoredValue(key).has_value());

    ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
    EXPECT_TRUE(old_engine.expired());
    ASSERT_TRUE(engine.getTentEngine()->available());
    EXPECT_TRUE(server.getStoredValue(key).has_value());
    EXPECT_EQ(server.deleteRequests(), 0);

    engine.freeEngine();
    EXPECT_FALSE(server.getStoredValue(key).has_value());
    EXPECT_EQ(server.deleteRequests(), 1);
#endif
}

TEST(TransferEngineConfigOverrideTest,
     FailedSameNameReinitializationPreservesPreviousEngine) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    EnvVarGuard tent_guard("MC_USE_TENT", "1");
    EnvVarGuard tev1_guard("MC_USE_TEV1", "0");
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"rpc_server_hostname":"127.0.0.1","rpc_server_port":0})");
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    const auto endpoint = buildHttpMetadataEndpoint(port);
    const auto key = buildMetadataKey(kSegmentName);

    mooncake::TransferEngine engine(false);
    ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
    std::weak_ptr<mooncake::tent::TransferEngine> original =
        engine.getTentEngine();
    ASSERT_TRUE(server.getStoredValue(key).has_value());

    EXPECT_NE(
        engine.init("http://127.0.0.1:1/metadata", kSegmentName, "", 0, "tcp"),
        0);
    EXPECT_EQ(engine.getTentEngine(), original.lock());
    EXPECT_TRUE(original.lock()->available());
    EXPECT_TRUE(server.getStoredValue(key).has_value());
    EXPECT_EQ(server.deleteRequests(), 0);

    engine.freeEngine();
    EXPECT_FALSE(server.getStoredValue(key).has_value());
    EXPECT_EQ(server.deleteRequests(), 1);
#endif
}

TEST(TransferEngineConfigOverrideTest,
     MalformedReplacementDoesNotTerminateCleanup) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    EnvVarGuard tent_guard("MC_USE_TENT", "1");
    EnvVarGuard tev1_guard("MC_USE_TEV1", "0");
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"rpc_server_hostname":"127.0.0.1","rpc_server_port":0})");
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    const auto endpoint = buildHttpMetadataEndpoint(port);
    const auto key = buildMetadataKey(kSegmentName);

    mooncake::TransferEngine engine(false);
    ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
    server.seed(key, "{malformed");
    EXPECT_NO_THROW(engine.freeEngine());
    EXPECT_EQ(server.getStoredValue(key), "{malformed");
    EXPECT_EQ(server.deleteRequests(), 0);
#endif
}

TEST(TransferEngineConfigOverrideTest,
     DifferentNameReinitializationDeletesOnlyRetiredMetadata) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    EnvVarGuard tent_guard("MC_USE_TENT", "1");
    EnvVarGuard tev1_guard("MC_USE_TEV1", "0");
    EnvVarGuard conf_guard(
        "MC_TENT_CONF",
        R"({"rpc_server_hostname":"127.0.0.1","rpc_server_port":0})");
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    const auto endpoint = buildHttpMetadataEndpoint(port);
    const auto first_key = buildMetadataKey(kSegmentName);
    const auto second_key = buildMetadataKey("store-segment-B");

    mooncake::TransferEngine engine(false);
    ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
    ASSERT_EQ(engine.init(endpoint, "store-segment-B", "", 0, "tcp"), 0);
    EXPECT_FALSE(server.getStoredValue(first_key).has_value());
    EXPECT_TRUE(server.getStoredValue(second_key).has_value());
    EXPECT_EQ(server.deleteRequests(), 1);

    engine.freeEngine();
    EXPECT_FALSE(server.getStoredValue(second_key).has_value());
    EXPECT_EQ(server.deleteRequests(), 2);
#endif
}
#endif

TEST(TransferEngineConfigOverrideTest,
     OwnershipCheckedDeleteRejectsMalformedMetadata) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    CentralSegmentRegistry registry("http", buildHttpMetadataEndpoint(port));
    auto expected = std::make_shared<SegmentDesc>();
    expected->name = kSegmentName;
    expected->type = SegmentType::Memory;
    expected->machine_id = "machine";
    expected->rpc_server_addr = "127.0.0.1:12345";
    expected->owner_id = "owner";
    const auto key = buildMetadataKey(kSegmentName);
    server.seed(key, "{malformed");

    SegmentDescRef current;
    auto read_status = registry.getSegmentDesc(current, kSegmentName);
    EXPECT_FALSE(read_status.ok());
    EXPECT_EQ(current, nullptr);
    auto delete_status =
        registry.deleteSegmentDescIfOwned(kSegmentName, expected);
    EXPECT_FALSE(delete_status.ok());
    EXPECT_EQ(server.getStoredValue(key), "{malformed");
    EXPECT_EQ(server.deleteRequests(), 0);
#endif
}

TEST(TransferEngineConfigOverrideTest,
     OwnershipCheckedDeleteRejectsUnsupportedSegmentType) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    CentralSegmentRegistry registry("http", buildHttpMetadataEndpoint(port));
    auto expected = std::make_shared<SegmentDesc>();
    expected->name = kSegmentName;
    expected->type = SegmentType::Memory;
    expected->machine_id = "machine";
    expected->rpc_server_addr = "127.0.0.1:12345";
    expected->owner_id = "owner";
    const auto key = buildMetadataKey(kSegmentName);
    json unsupported = *expected;
    unsupported["type"] = "future-transport";
    server.seed(key, unsupported.dump());

    SegmentDescRef current;
    auto read_status = registry.getSegmentDesc(current, kSegmentName);
    EXPECT_TRUE(read_status.IsMetadataError()) << read_status;
    EXPECT_EQ(current, nullptr);
    auto delete_status =
        registry.deleteSegmentDescIfOwned(kSegmentName, expected);
    EXPECT_TRUE(delete_status.IsMetadataError()) << delete_status;
    EXPECT_EQ(server.getStoredValue(key), unsupported.dump());
    EXPECT_EQ(server.deleteRequests(), 0);
#endif
}

TEST(TransferEngineConfigOverrideTest,
     OwnershipCheckedDeleteSupportsExactLegacyRecord) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port);
    ASSERT_TRUE(server.start());
    CentralSegmentRegistry registry("http", buildHttpMetadataEndpoint(port));
    auto expected = std::make_shared<SegmentDesc>();
    expected->name = kSegmentName;
    expected->type = SegmentType::Memory;
    expected->machine_id = "machine";
    expected->rpc_server_addr = "127.0.0.1:12345";
    expected->owner_id = "new-owner";
    auto legacy = std::make_shared<SegmentDesc>(*expected);
    legacy->owner_id.clear();
    json legacy_json = *legacy;
    json expected_json = *expected;
    EXPECT_FALSE(legacy_json.contains("owner_id"));
    EXPECT_EQ(expected_json.at("owner_id"), "new-owner");

    ASSERT_TRUE(registry.putSegmentDesc(legacy).ok());
    EXPECT_TRUE(registry.deleteSegmentDescIfOwned(kSegmentName, expected).ok());
    EXPECT_FALSE(
        server.getStoredValue(buildMetadataKey(kSegmentName)).has_value());

    auto replacement = std::make_shared<SegmentDesc>(*expected);
    replacement->owner_id = "replacement-owner";
    ASSERT_TRUE(registry.putSegmentDesc(replacement).ok());
    EXPECT_TRUE(registry.deleteSegmentDescIfOwned(kSegmentName, expected).ok());
    EXPECT_TRUE(
        server.getStoredValue(buildMetadataKey(kSegmentName)).has_value());
#endif
}

TEST(TransferEngineConfigOverrideTest,
     RegisterLocalMemoryIgnoresIncompatibleCallerLocation) {
#ifdef _WIN32
    GTEST_SKIP() << "Requires local HTTP metadata server support";
#else
    // registerLocalMemory observes existing memory; the NUMA probe is the
    // source of truth for transport selection. A caller-supplied location
    // must not overwrite the probe with an unknown or incompatible type.
    // The store's buildSegmentsLocation() emits "segments:4096:0,1" (a
    // classic TE NUMA-segment encoding TENT's type system does not
    // understand); blindly adopting it made getTypeEnum() return
    // MTYPE_UNKNOWN and broke transport selection (warmup "Unable to find
    // registered buffer"). The override must validate and keep the probe.
    const auto live_port = reserveUnusedTcpPort();
    TestHttpMetadataServer metadata_server(live_port);
    ASSERT_TRUE(metadata_server.start());
    const auto live_endpoint = buildHttpMetadataEndpoint(live_port);

    auto config = std::make_shared<Config>();
    config->set("metadata_type", "http");
    config->set("metadata_servers", live_endpoint);
    config->set("local_segment_name", kSegmentName);
    config->set("rpc_server_hostname", kLoopbackHostname);
    config->set("rpc_server_port", "0");
    configureTcpOnlyTransports(*config);

    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    // Register a host buffer with an incompatible caller location. The
    // probe classifies host memory as "cpu:N" or a wildcard; "segments:..."
    // is an unknown type to TENT and must be ignored in favor of the probe.
    constexpr size_t kBufSize = 4096;
    std::vector<char> buf(kBufSize, 0);
    MemoryOptions options;
    options.location = "segments:4096:0,1";
    std::vector<void*> addrs = {buf.data()};
    std::vector<size_t> sizes = {kBufSize};
    ASSERT_TRUE(engine.registerLocalMemory(addrs, sizes, options).ok());

    SegmentInfo info;
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    ASSERT_EQ(info.buffers.size(), 1u);
    // The buffer location must be the probed "cpu:..." form, NOT the
    // caller-supplied "segments:..." string.
    const auto& loc = info.buffers[0].location;
    // The probe may return "cpu:N" or the wildcard when NUMA topology is
    // unavailable. Both are valid probed locations; only the incompatible
    // caller-supplied encoding is forbidden.
    EXPECT_TRUE(loc == "*" || loc.find("cpu") != std::string::npos)
        << "expected probed cpu or wildcard location, got '" << loc << "'";
    EXPECT_EQ(loc.find("segments"), std::string::npos)
        << "caller 'segments:' must not leak into buffer location";

    engine.unregisterLocalMemory(buf.data(), kBufSize);
#endif
}

#ifdef MOONCAKE_TEST_TENT_COMPAT
TEST(TransferEngineConfigOverrideTest,
     FailedCompatibilityReinitPreservesPublishedEngine) {
#ifndef _WIN32
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    EnvVarGuard conf_guard("MC_TENT_CONF", R"({
        "rpc_server_hostname": "127.0.0.1",
        "rpc_server_port": 0
    })");
    for (const char* selector : {"MC_USE_TENT", "MC_USE_TEV1"}) {
        SCOPED_TRACE(selector);
        EnvVarGuard tent_guard(
            "MC_USE_TENT", std::string(selector) == "MC_USE_TENT" ? "1" : "0");
        EnvVarGuard tev1_guard(
            "MC_USE_TEV1", std::string(selector) == "MC_USE_TEV1" ? "1" : "0");
        const auto metadata_port = reserveUnusedTcpPort();
        TestHttpMetadataServer server(metadata_port);
        ASSERT_TRUE(server.start());
        const auto endpoint = buildHttpMetadataEndpoint(metadata_port);
        const auto key = buildMetadataKey(kSegmentName);
        std::weak_ptr<TransferEngine> original;
        uint16_t rpc_port = 0;
        {
            char buffer[16]{};
            mooncake::TransferEngine engine(false);
            ASSERT_TRUE(engine.isUsingTent());
            ASSERT_EQ(engine.init(endpoint, kSegmentName, "", 0, "tcp"), 0);
            ASSERT_TRUE(engine.getTentEngine()->available());
            ASSERT_EQ(engine.registerLocalMemory(buffer, sizeof(buffer)), 0);
            // Do not keep the old engine alive and hide premature destruction.
            original = engine.getTentEngine();
            const auto* identity = engine.getTentEngine().get();
            rpc_port = engine.getRpcPort();
            ASSERT_NE(rpc_port, 0);
            const auto address =
                std::string(kLoopbackHostname) + ":" + std::to_string(rpc_port);
            const auto published = server.getStoredValue(key);
            ASSERT_TRUE(published.has_value());
            // An owned client cannot reuse stale connections from other tests.
            CoroRpcAgent probe;
            std::string response;
            ASSERT_TRUE(probe.call(address, Probe, "", response).ok());

            EXPECT_EQ(engine.init("unsupported://127.0.0.1:1", kSegmentName, "",
                                  0, "tcp"),
                      ERR_CONTEXT);
            EXPECT_FALSE(original.expired());
            const auto current = engine.getTentEngine();
            EXPECT_EQ(current.get(), identity);
            EXPECT_EQ(engine.getMetadataConnectionString(), endpoint);
            EXPECT_EQ(engine.getRpcPort(), rpc_port);
            EXPECT_EQ(server.getStoredValue(key), published);
            EXPECT_EQ(server.deleteRequests(), 0);
            EXPECT_FALSE(connectToLoopback(rpc_port));
            EXPECT_TRUE(probe.call(address, Probe, "", response).ok());
            EXPECT_TRUE(current && current->available());
            if (current && current->available()) {
                // Exercise the original memory registration after rejection.
                EXPECT_EQ(engine.unregisterLocalMemory(buffer), 0);
            }
        }
        EXPECT_TRUE(original.expired());
        EXPECT_FALSE(server.getStoredValue(key).has_value());
        EXPECT_EQ(server.deleteRequests(), 1);
        EXPECT_EQ(
            connectToLoopback(rpc_port),
            asio::error::make_error_code(asio::error::connection_refused));
    }
#else
    GTEST_SKIP() << "Requires the local HTTP metadata fixture";
#endif
}
#endif

TEST(TransferEngineConfigOverrideTest,
     FailedInitialPublicationStopsRpcAndPreservesMetadata) {
#ifndef _WIN32
    EnvVarGuard force_tcp("MC_FORCE_TCP", "1");
    const auto port = reserveUnusedTcpPort();
    TestHttpMetadataServer server(port, true);
    ASSERT_TRUE(server.start());
    const std::string key = buildMetadataKey(kSegmentName);
    const std::string original = "existing-owner-metadata";
    server.seed(key, original);
    auto conf = std::make_shared<Config>();
    conf->set("metadata_type", "http");
    conf->set("metadata_servers", buildHttpMetadataEndpoint(port));
    conf->set("local_segment_name", kSegmentName);
    conf->set("rpc_server_hostname", kLoopbackHostname);
    conf->set("rpc_server_port", 0);
    configureTcpOnlyTransports(*conf);
    {
        TransferEngine engine(conf);
        EXPECT_FALSE(engine.available());
        EXPECT_EQ(engine.getRpcServerPort(), 0);
        // Observe the actual address sent during PUT, not the cleared getter.
        // The listener was live before rejection and must be closed while the
        // failed engine is still alive, without waiting for its destructor.
        ASSERT_NE(server.rejectedRpcPort(), 0);
        ASSERT_TRUE(server.rejectedRpcWasReachable());
        EXPECT_EQ(
            connectToLoopback(server.rejectedRpcPort()),
            asio::error::make_error_code(asio::error::connection_refused));
        EXPECT_EQ(server.getStoredValue(key), original);
        EXPECT_EQ(server.deleteRequests(), 0);
    }
    EXPECT_EQ(server.getStoredValue(key), original);
    EXPECT_EQ(server.deleteRequests(), 0);
#else
    GTEST_SKIP() << "Requires the local HTTP metadata fixture";
#endif
}

TEST(TransferEngineConfigOverrideTest, AscendEnvVarsConvertToTentConfig) {
    EnvVarGuard timeout_guard("MC_ASCEND_TRANSFER_TIMEOUT", "4321");
    EnvVarGuard legacy_timeout_guard("ASCEND_TRANSFER_TIMEOUT", "9999");
    EnvVarGuard base_port_guard("MC_ASCEND_BASE_PORT", "21000");
    EnvVarGuard legacy_port_guard("ASCEND_BASE_PORT", "22000");
    EnvVarGuard pool_guard("MC_ASCEND_THREAD_POOL_SIZE", "8");
    EnvVarGuard legacy_pool_guard("ASCEND_THREAD_POOL_SIZE", "4");
    EnvVarGuard tc_guard("MC_ASCEND_RDMA_TC", "106");
    EnvVarGuard sl_guard("MC_ASCEND_RDMA_SL", "3");
    EnvVarGuard lcr_guard("MC_ASCEND_LOCAL_COMM_RES", R"({"version":"1.4"})");
    EnvVarGuard grc_guard(
        "MC_ASCEND_GLOBAL_RESOURCE_CONFIG",
        R"({"comm_resource_config":{"protocol_desc":"roce:device"}})");
    EnvVarGuard shmem_guard("MC_ASCEND_USE_SHMEM", "1");
    EnvVarGuard pairwise_guard("MC_ASCEND_STANDALONE_PAIRWISE", "true");
    EnvVarGuard fabric_guard("MC_ASCEND_ENABLE_USE_FABRIC_MEM", "1");

    Config p2p_conf;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(p2p_conf).ok());
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/transfer_timeout_ms", 0),
              4321);
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/base_port", 0), 21000);
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/thread_pool_size", 0), 8);
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/rdma_tc", ""), "106");
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/rdma_sl", ""), "3");
    EXPECT_EQ(p2p_conf.get("transports/ascend_direct/local_comm_res", ""),
              R"({"version":"1.4"})");
    EXPECT_EQ(
        p2p_conf.get("transports/ascend_direct/global_resource_config", ""),
        R"({"comm_resource_config":{"protocol_desc":"roce:device"}})");
    EXPECT_TRUE(p2p_conf.get("transports/ascend_direct/use_shmem", false));
    EXPECT_TRUE(
        p2p_conf.get("transports/ascend_direct/standalone_pairwise", false));
    EXPECT_FALSE(p2p_conf.get("transports/ascend_direct/fabric_mem", false));

    Config store_conf;
    store_conf.set("transports/ascend_direct/store_te_init", true);
    ASSERT_TRUE(ConfigHelper().loadFromEnv(store_conf).ok());
    EXPECT_TRUE(store_conf.get("transports/ascend_direct/fabric_mem", false));
}

TEST(TransferEngineConfigOverrideTest,
     LegacyAscendEnvVarsFallbackWhenMcPrefixUnset) {
    EnvVarGuard mc_timeout_guard("MC_ASCEND_TRANSFER_TIMEOUT", "");
    EnvVarGuard mc_base_port_guard("MC_ASCEND_BASE_PORT", "");
    EnvVarGuard mc_pool_guard("MC_ASCEND_THREAD_POOL_SIZE", "");
    EnvVarGuard mc_tc_guard("MC_ASCEND_RDMA_TC", "");
    EnvVarGuard mc_sl_guard("MC_ASCEND_RDMA_SL", "");
    EnvVarGuard timeout_guard("ASCEND_TRANSFER_TIMEOUT", "3456");
    EnvVarGuard base_port_guard("ASCEND_BASE_PORT", "23000");
    EnvVarGuard pool_guard("ASCEND_THREAD_POOL_SIZE", "12");
    EnvVarGuard tc_guard("ASCEND_RDMA_TC", "192");
    EnvVarGuard sl_guard("ASCEND_RDMA_SL", "5");

    Config conf;
    ASSERT_TRUE(ConfigHelper().loadFromEnv(conf).ok());
    EXPECT_EQ(conf.get("transports/ascend_direct/transfer_timeout_ms", 0),
              3456);
    EXPECT_EQ(conf.get("transports/ascend_direct/base_port", 0), 23000);
    EXPECT_EQ(conf.get("transports/ascend_direct/thread_pool_size", 0), 12);
    EXPECT_EQ(conf.get("transports/ascend_direct/rdma_tc", ""), "192");
    EXPECT_EQ(conf.get("transports/ascend_direct/rdma_sl", ""), "5");
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
