#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>

#include <csignal>
#include <cstdint>
#include <memory>
#include <string>

#include <ylt/coro_http/coro_http_client.hpp>

#include "client/p2p_client_config_builder.h"
#include "client/p2p_client_service.h"
#include "client/runtime_config_store.h"
#include "test_p2p_server_helpers.h"
#include "common/types.h"

namespace mooncake {
namespace testing {

class RuntimeConfigTest : public ::testing::Test {
   protected:
    static std::shared_ptr<P2PClientService> CreateP2PClient(
        const std::string& host_name, uint32_t rpc_port, uint16_t http_port) {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                host_name, "P2PHANDSHAKE", "tcp", std::nullopt, master_address_,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})",
                0, nullptr, "", rpc_port, 2, 300 * 1024 * 1024, 5 * 60 * 1000,
                "te", 32, http_port, true)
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
        google::InitGoogleLogging("RuntimeConfigTest");
        FLAGS_logtostderr = 1;

        ASSERT_TRUE(master_.Start());
        master_address_ = master_.master_address();

        const uint32_t rpc_port = 0;
        client_ = CreateP2PClient("localhost:18951", rpc_port, /*http_port=*/0);
        ASSERT_NE(client_, nullptr);
        ASSERT_TRUE(client_->IsHttpServerEnabled());
        const auto http_port = client_->GetHttpPort();
        ASSERT_NE(http_port, 0);
        http_base_url_ = "http://127.0.0.1:" + std::to_string(http_port);
    }

    static void TearDownTestSuite() {
        client_.reset();
        master_.Stop();
        google::ShutdownGoogleLogging();
    }

    RuntimeConfigStore& p2p_store() { return client_->getRuntimeConfigStore(); }

    static std::string Url(const std::string& path,
                           const std::string& query = "") {
        return query.empty() ? http_base_url_ + path
                             : http_base_url_ + path + "?" + query;
    }

    struct HttpResponse {
        int status;
        std::string body;
    };

    static HttpResponse HttpGet(const std::string& url) {
        coro_http::coro_http_client c;
        auto resp = c.get(url);
        return {resp.status, std::string(resp.resp_body)};
    }

    static HttpResponse HttpPost(const std::string& url,
                                 std::string body = "") {
        coro_http::coro_http_client c;
        auto resp =
            c.post(url, std::move(body), coro_http::req_content_type::json);
        return {resp.status, std::string(resp.resp_body)};
    }

    static Json::Value ParseJson(std::string_view str) {
        Json::Value val;
        Json::CharReaderBuilder builder;
        auto reader =
            std::unique_ptr<Json::CharReader>(builder.newCharReader());
        std::string errors;
        reader->parse(str.data(), str.data() + str.size(), &val, &errors);
        return val;
    }

    static InProcP2PMaster master_;
    static std::string master_address_;
    static std::shared_ptr<P2PClientService> client_;
    static std::string http_base_url_;
};

InProcP2PMaster RuntimeConfigTest::master_;
std::string RuntimeConfigTest::master_address_;
std::shared_ptr<P2PClientService> RuntimeConfigTest::client_ = nullptr;
std::string RuntimeConfigTest::http_base_url_;

TEST_F(RuntimeConfigTest, KvcsEnablementIsStartupOnly) {
    const auto before = HttpGet(Url("/kvcs/config"));
    ASSERT_EQ(before.status, 200);
    const auto status = ParseJson(before.body);
    ASSERT_TRUE(status["enabled"].isBool());
    EXPECT_FALSE(status["enabled"].asBool());
    EXPECT_EQ(HttpPost(Url("/kvcs/config", "enabled=true")).status, 404);

    const auto full = HttpGet(Url("/config"));
    ASSERT_EQ(full.status, 200);
    const auto config = ParseJson(full.body);
    EXPECT_FALSE(config.isMember("kvcs_enabled"));
    EXPECT_EQ(config, ParseJson(p2p_store().exportConfig().toStyledString()));

    const auto round_trip = HttpPost(Url("/config/update"), full.body);
    EXPECT_EQ(round_trip.status, 200);
    EXPECT_EQ(ParseJson(round_trip.body), config);

    auto rejected = config;
    rejected["write"]["max_candidates"] =
        config["write"]["max_candidates"].asUInt64() + 1;
    rejected["read"]["max_candidates"] =
        config["read"]["max_candidates"].asUInt64() + 1;
    const bool enabled = status["enabled"].asBool();
    for (const bool requested : {enabled, !enabled}) {
        SCOPED_TRACE(requested);
        rejected["kvcs_enabled"] = requested;
        const auto response =
            HttpPost(Url("/config/update"), rejected.toStyledString());
        EXPECT_EQ(response.status, 400);
        const auto current = HttpGet(Url("/config"));
        ASSERT_EQ(current.status, 200);
        EXPECT_EQ(ParseJson(current.body), config);
        const auto after = HttpGet(Url("/kvcs/config"));
        ASSERT_EQ(after.status, 200);
        EXPECT_EQ(ParseJson(after.body), status);
    }
}

TEST_F(RuntimeConfigTest, KvcsStartupConfigRejectsNonBoolean) {
    P2PClientConfig config;
    config.runtime_config_json["kvcs_enabled"] = "true";
    P2PClientService client("P2PHANDSHAKE", 0, /*enable_http_server=*/false, {},
                            /*enable_metric_collection=*/false);
    EXPECT_EQ(client.Init(config), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// Store: construction defaults
// ============================================================================

TEST_F(RuntimeConfigTest, P2PStoreReturnsNativeDefaults) {
    auto wc = p2p_store().getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_EQ(cfg.strategy, P2PClientSelectionStrategy::RANDOM);
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.5);
    EXPECT_DOUBLE_EQ(cfg.local_write_waterline, 0.5);
    EXPECT_TRUE(cfg.top_tier_only);
    EXPECT_EQ(cfg.max_candidates, 2u);
    auto rc = p2p_store().getDefaultReadConfig();
    EXPECT_EQ(rc.max_candidates, 0u);
    EXPECT_TRUE(p2p_store().exportConfig()["read"].isMember("p2p_config"));
    EXPECT_TRUE(rc.tag_filters.empty());
    EXPECT_EQ(rc.priority_limit, 0);

    auto response = HttpGet(Url("/config/get", "section=read&key=p2p_config"));
    ASSERT_EQ(response.status, 200);
    auto json = ParseJson(response.body);
    ASSERT_TRUE(json["tag_filters"].isArray());
    EXPECT_TRUE(json["tag_filters"].empty());
    EXPECT_EQ(json["priority_limit"].asInt(), 0);
    auto set_default =
        HttpPost(Url("/config/set", "section=read&key=p2p_config"), "{}");
    ASSERT_EQ(set_default.status, 200);
    EXPECT_EQ(ParseJson(set_default.body)["p2p_config"], json);
}

// ============================================================================
// Store: P2P write patch
// ============================================================================

TEST_F(RuntimeConfigTest, UpdateP2PWriteConfigPatch) {
    Json::Value patch;
    patch["remote_weight"] = 0.75;
    patch["top_tier_only"] = true;
    patch["max_candidates"] = 5;
    patch["priority_limit"] = 10;
    p2p_store().updateWriteConfig(patch);

    auto wc = p2p_store().getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.75);
    EXPECT_TRUE(cfg.top_tier_only);
    EXPECT_EQ(cfg.max_candidates, 5u);
    EXPECT_EQ(cfg.priority_limit, 10);
}

TEST_F(RuntimeConfigTest, UpdateP2PWriteConfigRemoteWeightClamped) {
    Json::Value patch;
    patch["remote_weight"] = 5.0;  // out of range -> clamped to 1.0
    p2p_store().updateWriteConfig(patch);
    EXPECT_DOUBLE_EQ(p2p_store().getDefaultWriteConfig().remote_weight, 1.0);

    Json::Value patch2;
    patch2["remote_weight"] = -1.0;  // out of range -> clamped to 0.0
    p2p_store().updateWriteConfig(patch2);
    EXPECT_DOUBLE_EQ(p2p_store().getDefaultWriteConfig().remote_weight, 0.0);
}

TEST_F(RuntimeConfigTest, UpdateP2PWriteConfigLocalWriteWaterline) {
    Json::Value patch;
    patch["local_write_waterline"] = 0.8;
    p2p_store().updateWriteConfig(patch);
    EXPECT_DOUBLE_EQ(p2p_store().getDefaultWriteConfig().local_write_waterline,
                     0.8);

    // Clamp test
    Json::Value patch2;
    patch2["local_write_waterline"] = 2.0;
    p2p_store().updateWriteConfig(patch2);
    EXPECT_DOUBLE_EQ(p2p_store().getDefaultWriteConfig().local_write_waterline,
                     1.0);
}

TEST_F(RuntimeConfigTest, ValidateWriteConfigRejectsContradiction) {
    // Use a fresh store to avoid interference from other tests.
    RuntimeConfigStore store;
    // Contradiction 1: waterline=0 (forbid local write) + remote_weight=0
    // (forbid remote routing) -> dead end.
    {
        Json::Value patch;
        patch["remote_weight"] = 0.0;
        patch["local_write_waterline"] = 0.0;
        EXPECT_FALSE(store.updateWriteConfig(patch));
    }
    // Contradiction 2: waterline=1 (forbid remote write) + remote_weight=1
    // (forbid local routing) -> dead end (defensive).
    {
        Json::Value patch;
        patch["remote_weight"] = 1.0;
        patch["local_write_waterline"] = 1.0;
        EXPECT_FALSE(store.updateWriteConfig(patch));
    }
    const auto cfg = store.getDefaultWriteConfig();
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.5);
    EXPECT_DOUBLE_EQ(cfg.local_write_waterline, 0.5);
}

TEST_F(RuntimeConfigTest, ValidateWriteConfigAllowsValidCombos) {
    // waterline=0 + remote_weight=0.5 -> OK (waterline disabled)
    Json::Value patch;
    patch["remote_weight"] = 0.5;
    patch["local_write_waterline"] = 0.0;
    EXPECT_TRUE(p2p_store().updateWriteConfig(patch));
    const auto cfg1 = p2p_store().getDefaultWriteConfig();
    EXPECT_DOUBLE_EQ(cfg1.remote_weight, 0.5);
    EXPECT_DOUBLE_EQ(cfg1.local_write_waterline, 0.0);

    // waterline=0.8 + remote_weight=0 -> OK
    Json::Value patch2;
    patch2["remote_weight"] = 0.0;
    patch2["local_write_waterline"] = 0.8;
    EXPECT_TRUE(p2p_store().updateWriteConfig(patch2));
    const auto cfg2 = p2p_store().getDefaultWriteConfig();
    EXPECT_DOUBLE_EQ(cfg2.remote_weight, 0.0);
    EXPECT_DOUBLE_EQ(cfg2.local_write_waterline, 0.8);

    // waterline=0 + remote_weight=1 -> OK (forbid local write + forbid local
    // route = force remote from both sides)
    Json::Value patch3;
    patch3["remote_weight"] = 1.0;
    patch3["local_write_waterline"] = 0.0;
    EXPECT_TRUE(p2p_store().updateWriteConfig(patch3));
    const auto cfg3 = p2p_store().getDefaultWriteConfig();
    EXPECT_DOUBLE_EQ(cfg3.remote_weight, 1.0);
    EXPECT_DOUBLE_EQ(cfg3.local_write_waterline, 0.0);

    // waterline=1 + remote_weight=0 -> OK (forbid remote write + forbid
    // remote route = force local from both sides)
    Json::Value patch4;
    patch4["remote_weight"] = 0.0;
    patch4["local_write_waterline"] = 1.0;
    EXPECT_TRUE(p2p_store().updateWriteConfig(patch4));
    const auto cfg4 = p2p_store().getDefaultWriteConfig();
    EXPECT_DOUBLE_EQ(cfg4.remote_weight, 0.0);
    EXPECT_DOUBLE_EQ(cfg4.local_write_waterline, 1.0);
}

TEST_F(RuntimeConfigTest, UpdateP2PWriteConfigStrategy) {
    for (auto strategy : {P2PClientSelectionStrategy::CAPACITY_PRIORITY,
                          P2PClientSelectionStrategy::RANDOM}) {
        Json::Value patch;
        patch["strategy"] = static_cast<int>(strategy);
        ASSERT_TRUE(p2p_store().updateWriteConfig(patch));
        EXPECT_EQ(p2p_store().getDefaultWriteConfig().strategy, strategy);
    }
}

TEST_F(RuntimeConfigTest, UpdateP2PWriteConfigTagFilters) {
    Json::Value patch;
    Json::Value tags(Json::arrayValue);
    tags.append("gpu");
    tags.append("high_priority");
    patch["tag_filters"] = tags;
    p2p_store().updateWriteConfig(patch);

    auto wc3 = p2p_store().getDefaultWriteConfig();
    auto& cfg3 = wc3;
    ASSERT_EQ(cfg3.tag_filters.size(), 2u);
    EXPECT_EQ(cfg3.tag_filters[0], "gpu");
}

// ============================================================================
// Store: read config patch
// ============================================================================

TEST_F(RuntimeConfigTest, UpdateReadConfigPatch) {
    Json::Value patch;
    patch["max_candidates"] = 10;
    p2p_store().updateReadConfig(patch);
    EXPECT_EQ(p2p_store().getDefaultReadConfig().max_candidates, 10u);
}

TEST_F(RuntimeConfigTest, UpdateReadConfigP2PExtra) {
    Json::Value patch;
    Json::Value p2p;
    Json::Value tags(Json::arrayValue);
    tags.append("ssd");
    p2p["tag_filters"] = tags;
    p2p["priority_limit"] = 5;
    patch["p2p_config"] = p2p;
    p2p_store().updateReadConfig(patch);

    auto rc = p2p_store().getDefaultReadConfig();
    ASSERT_TRUE(p2p_store().exportConfig()["read"].isMember("p2p_config"));
    EXPECT_EQ(rc.priority_limit, 5);
    ASSERT_EQ(rc.tag_filters.size(), 1u);
    EXPECT_EQ(rc.tag_filters[0], "ssd");
}

// ============================================================================
// Store: patch semantics
// ============================================================================

TEST_F(RuntimeConfigTest, PatchPreservesUnmentionedFields) {
    Json::Value p1;
    p1["remote_weight"] = 0.9;
    p2p_store().updateWriteConfig(p1);
    Json::Value p2;
    p2["max_candidates"] = 7;
    p2p_store().updateWriteConfig(p2);

    auto wc = p2p_store().getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.9);
    EXPECT_EQ(cfg.max_candidates, 7u);
}

// ============================================================================
// Store: loadFromJson
// ============================================================================

TEST_F(RuntimeConfigTest, LoadFromJsonBothSections) {
    RuntimeConfigStore store;
    Json::Value root;
    root["write"]["remote_weight"] = 0.9;
    root["write"]["max_candidates"] = 3;
    root["read"]["max_candidates"] = 8;
    store.loadFromJson(root);

    auto wc = store.getDefaultWriteConfig();
    auto& wcfg = wc;
    EXPECT_EQ(wcfg.strategy, P2PClientSelectionStrategy::RANDOM);
    EXPECT_DOUBLE_EQ(wcfg.remote_weight, 0.9);
    EXPECT_EQ(wcfg.max_candidates, 3u);
    EXPECT_EQ(store.getDefaultReadConfig().max_candidates, 8u);
}

TEST_F(RuntimeConfigTest, LoadFromJsonNullIsNoOp) {
    RuntimeConfigStore store;
    store.loadFromJson(Json::Value());
    auto wc = store.getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.5);
    EXPECT_EQ(cfg.max_candidates, 2u);
}

// ============================================================================
// Store: exportConfig + round trip
// ============================================================================

TEST_F(RuntimeConfigTest, ExportRoundTrip) {
    RuntimeConfigStore s1;
    Json::Value input;
    input["write"]["max_candidates"] = 4;
    input["write"]["remote_weight"] = 0.9;
    input["write"]["local_write_waterline"] = 0.7;
    input["read"]["max_candidates"] = 6;
    s1.loadFromJson(input);

    RuntimeConfigStore s2;
    s2.loadFromJson(s1.exportConfig());

    auto wc1 = s1.getDefaultWriteConfig();
    auto wc2 = s2.getDefaultWriteConfig();
    auto& w1 = wc1;
    auto& w2 = wc2;
    EXPECT_EQ(w1.max_candidates, w2.max_candidates);
    EXPECT_DOUBLE_EQ(w1.remote_weight, w2.remote_weight);
    EXPECT_EQ(s1.getDefaultReadConfig().max_candidates,
              s2.getDefaultReadConfig().max_candidates);
}

TEST_F(RuntimeConfigTest, NativeReadConfigAlwaysExportsCompleteJson) {
    RuntimeConfigStore store;
    const auto defaults = store.exportConfig();
    ASSERT_TRUE(defaults["read"]["p2p_config"].isObject());
    EXPECT_EQ(defaults["read"]["max_candidates"].asUInt64(), 0u);
    ASSERT_TRUE(defaults["read"]["p2p_config"]["tag_filters"].isArray());
    EXPECT_TRUE(defaults["read"]["p2p_config"]["tag_filters"].empty());
    EXPECT_EQ(defaults["read"]["p2p_config"]["priority_limit"].asInt(), 0);

    RuntimeConfigStore default_round_trip;
    ASSERT_TRUE(default_round_trip.loadFromJson(defaults));
    EXPECT_EQ(default_round_trip.exportConfig(), defaults);

    Json::Value patch;
    patch["p2p_config"] = Json::Value(Json::objectValue);
    store.updateReadConfig(patch);
    EXPECT_EQ(store.exportConfig(), defaults);

    patch["p2p_config"]["tag_filters"].append("ssd");
    patch["p2p_config"]["priority_limit"] = 7;
    store.updateReadConfig(patch);
    const auto read = store.getDefaultReadConfig();
    EXPECT_EQ(read.tag_filters, (std::vector<std::string>{"ssd"}));
    EXPECT_EQ(read.priority_limit, 7);

    const auto patched = store.exportConfig();
    store.updateReadConfig(patch);
    EXPECT_EQ(store.exportConfig(), patched);
    Json::Value empty;
    empty["p2p_config"] = Json::Value(Json::objectValue);
    store.updateReadConfig(empty);
    EXPECT_EQ(store.exportConfig(), patched);
    store.updateReadConfig(Json::Value(Json::objectValue));
    EXPECT_EQ(store.exportConfig(), patched);

    RuntimeConfigStore restored;
    ASSERT_TRUE(restored.loadFromJson(store.exportConfig()));
    EXPECT_EQ(restored.exportConfig(), store.exportConfig());
    EXPECT_EQ(restored.getDefaultReadConfig().tag_filters, read.tag_filters);
    EXPECT_EQ(restored.getDefaultReadConfig().priority_limit, 7);

    Json::Value invalid;
    invalid["p2p_config"] = Json::Value();
    restored.updateReadConfig(invalid);
    EXPECT_EQ(restored.exportConfig(), store.exportConfig());
    invalid["p2p_config"] = "not an object";
    restored.updateReadConfig(invalid);
    EXPECT_EQ(restored.exportConfig(), store.exportConfig());
}

// ============================================================================
// HTTP: GET endpoints
// ============================================================================

TEST_F(RuntimeConfigTest, HttpGetAllConfig) {
    auto resp = HttpGet(Url("/config"));
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(resp.body);
    EXPECT_TRUE(json.isMember("write"));
    EXPECT_TRUE(json.isMember("read"));
}

TEST_F(RuntimeConfigTest, HttpGetWriteConfig) {
    auto resp = HttpGet(Url("/config/write"));
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(resp.body);
    EXPECT_TRUE(json.isMember("remote_weight"));
    EXPECT_TRUE(json.isMember("local_write_waterline"));
    EXPECT_TRUE(json.isMember("max_candidates"));
}

TEST_F(RuntimeConfigTest, HttpGetReadConfig) {
    auto resp = HttpGet(Url("/config/read"));
    ASSERT_EQ(resp.status, 200);
    EXPECT_TRUE(ParseJson(resp.body).isMember("max_candidates"));
}

// ============================================================================
// HTTP: POST update endpoints
// ============================================================================

TEST_F(RuntimeConfigTest, HttpUpdateWriteConfig) {
    auto resp = HttpPost(Url("/config/update_write"),
                         R"({"remote_weight": 0.9, "max_candidates": 5})");
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(resp.body);
    EXPECT_DOUBLE_EQ(json["remote_weight"].asDouble(), 0.9);
    EXPECT_EQ(json["max_candidates"].asUInt64(), 5u);

    auto get_json = ParseJson(HttpGet(Url("/config/write")).body);
    EXPECT_EQ(get_json["max_candidates"].asUInt64(), 5u);
}

TEST_F(RuntimeConfigTest, HttpUpdateWriteConfigInvalidJson) {
    EXPECT_EQ(HttpPost(Url("/config/update_write"), "not json").status, 400);
}

TEST_F(RuntimeConfigTest, HttpUpdateReadConfig) {
    auto resp =
        HttpPost(Url("/config/update_read"), R"({"max_candidates": 8})");
    ASSERT_EQ(resp.status, 200);
    EXPECT_EQ(ParseJson(resp.body)["max_candidates"].asUInt64(), 8u);
}

TEST_F(RuntimeConfigTest, HttpUpdateFull) {
    auto resp = HttpPost(
        Url("/config/update"),
        R"({"write":{"max_candidates":3},"read":{"max_candidates":7}})");
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(resp.body);
    EXPECT_EQ(json["write"]["max_candidates"].asUInt64(), 3u);
    EXPECT_EQ(json["read"]["max_candidates"].asUInt64(), 7u);
}

// ============================================================================
// HTTP: single field get/set
// ============================================================================

TEST_F(RuntimeConfigTest, HttpGetSingleField) {
    HttpPost(Url("/config/update_write"), R"({"priority_limit": 42})");
    auto resp = HttpGet(Url("/config/get", "section=write&key=priority_limit"));
    ASSERT_EQ(resp.status, 200);
    EXPECT_EQ(ParseJson(resp.body).asInt(), 42);
}

TEST_F(RuntimeConfigTest, HttpGetSingleFieldMissingParams) {
    EXPECT_EQ(HttpGet(Url("/config/get", "section=write")).status, 400);
    EXPECT_EQ(HttpGet(Url("/config/get")).status, 400);
}

TEST_F(RuntimeConfigTest, HttpGetSingleFieldNotFound) {
    EXPECT_EQ(
        HttpGet(Url("/config/get", "section=write&key=nonexistent")).status,
        404);
}

TEST_F(RuntimeConfigTest, HttpSetSingleField) {
    auto resp =
        HttpPost(Url("/config/set", "section=write&key=early_return"), "false");
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(HttpGet(Url("/config/write")).body);
    EXPECT_FALSE(json["early_return"].asBool());
}

TEST_F(RuntimeConfigTest, HttpSetSingleFieldReadSection) {
    auto resp =
        HttpPost(Url("/config/set", "section=read&key=max_candidates"), "99");
    ASSERT_EQ(resp.status, 200);
    auto json2 = ParseJson(HttpGet(Url("/config/read")).body);
    EXPECT_EQ(json2["max_candidates"].asUInt64(), 99u);
}

TEST_F(RuntimeConfigTest, HttpSetSingleFieldReadP2PObject) {
    auto response = HttpPost(Url("/config/set", "section=read&key=p2p_config"),
                             R"({"tag_filters":["ssd"],"priority_limit":7})");
    ASSERT_EQ(response.status, 200);
    auto exported = ParseJson(response.body);
    EXPECT_EQ(exported["p2p_config"]["priority_limit"].asInt(), 7);

    auto field = HttpGet(Url("/config/get", "section=read&key=p2p_config"));
    ASSERT_EQ(field.status, 200);
    auto config = ParseJson(field.body);
    ASSERT_TRUE(config["tag_filters"].isArray());
    ASSERT_EQ(config["tag_filters"].size(), 1u);
    EXPECT_EQ(config["tag_filters"][0].asString(), "ssd");
    EXPECT_EQ(config["priority_limit"].asInt(), 7);
}

TEST_F(RuntimeConfigTest, HttpSetSingleFieldMissingParams) {
    EXPECT_EQ(HttpPost(Url("/config/set", "section=write"), "false").status,
              400);
}

TEST_F(RuntimeConfigTest, HttpSetSingleFieldUnknownSection) {
    EXPECT_EQ(
        HttpPost(Url("/config/set", "section=unknown&key=foo"), "1").status,
        400);
}

// /config/set returns 404 for unknown keys.

TEST_F(RuntimeConfigTest, HttpSetSingleFieldUnknownKey) {
    auto resp =
        HttpPost(Url("/config/set", "section=write&key=nonexistent_key"), "42");
    EXPECT_EQ(resp.status, 404);
}

TEST_F(RuntimeConfigTest, HttpSetSingleFieldUnknownKeyReadSection) {
    auto resp =
        HttpPost(Url("/config/set", "section=read&key=nonexistent_key"), "42");
    EXPECT_EQ(resp.status, 404);
}

// applyPatch ignores values with incorrect JSON types.

TEST_F(RuntimeConfigTest, ApplyPatchIgnoresWrongTypes) {
    RuntimeConfigStore store;

    Json::Value bad;
    bad["max_candidates"] = "not_a_number";
    bad["remote_weight"] = "not_a_number";
    bad["local_write_waterline"] = "not_a_number";
    bad["top_tier_only"] = 123;
    bad["strategy"] = Json::Value(Json::arrayValue);
    bad["tag_filters"] = false;
    bad["priority_limit"] = Json::Value(Json::objectValue);
    store.updateWriteConfig(bad);

    auto wc = store.getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_EQ(cfg.max_candidates, 2u);
    EXPECT_DOUBLE_EQ(cfg.remote_weight, 0.5);
    EXPECT_DOUBLE_EQ(cfg.local_write_waterline, 0.5);
    EXPECT_TRUE(cfg.top_tier_only);
    EXPECT_EQ(cfg.strategy, P2PClientSelectionStrategy::RANDOM);
    EXPECT_TRUE(cfg.tag_filters.empty());
    EXPECT_EQ(cfg.priority_limit, 0);
}

TEST_F(RuntimeConfigTest, HttpUpdateWriteConfigWrongTypesNoEffect) {
    HttpPost(Url("/config/update_write"),
             R"({"max_candidates": 10, "remote_weight": 0.9})");

    auto resp =
        HttpPost(Url("/config/update_write"),
                 R"({"max_candidates": "bad", "remote_weight": "bad"})");
    ASSERT_EQ(resp.status, 200);

    auto json = ParseJson(HttpGet(Url("/config/write")).body);
    EXPECT_EQ(json["max_candidates"].asUInt64(), 10u);
    EXPECT_DOUBLE_EQ(json["remote_weight"].asDouble(), 0.9);
}

// loadFromJson updates read/write configuration atomically.

TEST_F(RuntimeConfigTest, LoadFromJsonAtomicUpdate) {
    RuntimeConfigStore store;

    Json::Value root;
    root["write"]["max_candidates"] = 11;
    root["read"]["max_candidates"] = 22;
    store.loadFromJson(root);

    auto exported = store.exportConfig();
    EXPECT_EQ(exported["write"]["max_candidates"].asUInt64(), 11u);
    EXPECT_EQ(exported["read"]["max_candidates"].asUInt64(), 22u);
}

// ============================================================================
// Store: loadFromJson with non-object input
// ============================================================================

TEST_F(RuntimeConfigTest, LoadFromJsonArrayIsNoOp) {
    RuntimeConfigStore store;
    Json::Value arr(Json::arrayValue);
    arr.append(1);
    store.loadFromJson(arr);
    auto wc = store.getDefaultWriteConfig();
    EXPECT_EQ(wc.max_candidates, 2u);
}

TEST_F(RuntimeConfigTest, LoadFromJsonStringIsNoOp) {
    RuntimeConfigStore store;
    store.loadFromJson(Json::Value("hello"));
    auto wc = store.getDefaultWriteConfig();
    EXPECT_EQ(wc.max_candidates, 2u);
}

TEST_F(RuntimeConfigTest, LoadFromJsonNumberIsNoOp) {
    RuntimeConfigStore store;
    store.loadFromJson(Json::Value(42));
    auto wc = store.getDefaultWriteConfig();
    EXPECT_EQ(wc.max_candidates, 2u);
}

// ============================================================================
// Store: applyPatch with non-object input
// ============================================================================

TEST_F(RuntimeConfigTest, UpdateWriteConfigNonObjectIsNoOp) {
    RuntimeConfigStore store;
    store.updateWriteConfig(Json::Value("not an object"));
    store.updateWriteConfig(Json::Value(Json::arrayValue));
    store.updateWriteConfig(Json::Value(123));
    auto wc = store.getDefaultWriteConfig();
    auto& cfg = wc;
    EXPECT_EQ(cfg.max_candidates, 2u);
}

TEST_F(RuntimeConfigTest, UpdateReadConfigNonObjectIsNoOp) {
    RuntimeConfigStore store;
    store.updateReadConfig(Json::Value(false));
    store.updateReadConfig(Json::Value(Json::arrayValue));
    auto rc = store.getDefaultReadConfig();
    EXPECT_EQ(rc.max_candidates, 0u);
}

// ============================================================================
// HTTP: empty body returns 400
// ============================================================================

TEST_F(RuntimeConfigTest, HttpUpdateWriteEmptyBody) {
    EXPECT_EQ(HttpPost(Url("/config/update_write"), "").status, 400);
}

TEST_F(RuntimeConfigTest, HttpUpdateReadEmptyBody) {
    EXPECT_EQ(HttpPost(Url("/config/update_read"), "").status, 400);
}

TEST_F(RuntimeConfigTest, HttpUpdateFullEmptyBody) {
    EXPECT_EQ(HttpPost(Url("/config/update"), "").status, 400);
}

// ============================================================================
// HTTP: non-object body returns 400
// ============================================================================

TEST_F(RuntimeConfigTest, HttpUpdateWriteArrayBody) {
    EXPECT_EQ(HttpPost(Url("/config/update_write"), "[1,2,3]").status, 400);
}

TEST_F(RuntimeConfigTest, HttpUpdateReadStringBody) {
    EXPECT_EQ(HttpPost(Url("/config/update_read"), R"("hello")").status, 400);
}

TEST_F(RuntimeConfigTest, HttpUpdateFullNumberBody) {
    EXPECT_EQ(HttpPost(Url("/config/update"), "42").status, 400);
}

// ============================================================================
// HTTP: /config/set accepts primitive body
// ============================================================================

TEST_F(RuntimeConfigTest, HttpSetPrimitiveBool) {
    HttpPost(Url("/config/update_write"), R"({"top_tier_only": false})");
    auto resp =
        HttpPost(Url("/config/set", "section=write&key=top_tier_only"), "true");
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(HttpGet(Url("/config/write")).body);
    EXPECT_TRUE(json["top_tier_only"].asBool());
}

TEST_F(RuntimeConfigTest, HttpSetPrimitiveInt) {
    auto resp =
        HttpPost(Url("/config/set", "section=write&key=max_candidates"), "7");
    ASSERT_EQ(resp.status, 200);
    auto json = ParseJson(HttpGet(Url("/config/write")).body);
    EXPECT_EQ(json["max_candidates"].asUInt64(), 7u);
}

TEST_F(RuntimeConfigTest, HttpUpdateWriteConfigRejectsInvalid) {
    // POST /config/update_write with contradictory config -> 400
    auto resp =
        HttpPost(Url("/config/update_write"),
                 R"({"remote_weight": 0.0, "local_write_waterline": 0.0})");
    EXPECT_EQ(resp.status, 400);
}

TEST_F(RuntimeConfigTest, HttpSetRejectsInvalid) {
    // Default waterline=0.5, so setting remote_weight=0 alone is valid.
    // Then setting waterline=0 while remote_weight=0 is contradictory
    // (forbid local write + forbid remote route = dead end) -> 400.
    // First ensure remote_weight is 0.5 (already the default, but be explicit).
    HttpPost(Url("/config/set", "section=write&key=remote_weight"), "0.5");
    // remote_weight=0 is valid because waterline=0.5 > 0 (not an extreme).
    auto ok =
        HttpPost(Url("/config/set", "section=write&key=remote_weight"), "0.0");
    EXPECT_EQ(ok.status, 200);
    // Now try to set waterline=0 while remote_weight=0 -> 400
    auto bad = HttpPost(
        Url("/config/set", "section=write&key=local_write_waterline"), "0.0");
    EXPECT_EQ(bad.status, 400);
}

}  // namespace testing
}  // namespace mooncake
