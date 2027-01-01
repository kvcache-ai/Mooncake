#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_server.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "conductor/kvevent/conductor_service.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/engine_version.h"
#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/cache_layout.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "event_manager_test_peer.h"
#include "prefix_indexer_test_peer.h"

namespace mooncake::conductor::kvevent {
namespace {

using common::PublisherKind;
using coro_http::coro_http_request;
using coro_http::coro_http_response;
using coro_http::status_type;
using namespace std::chrono_literals;

StaticServiceConfig Engine(std::string instance_id, PublisherKind kind,
                           int zmq_port, std::optional<std::string> http_origin,
                           int rank = 0) {
    const bool sglang = kind == PublisherKind::kSglang;
    common::ServiceConfig service{
        .endpoint = "tcp://127.0.0.1:" + std::to_string(zmq_port),
        .publisher_kind = kind,
        .model_name = sglang ? "sglang-test-model" : "vllm-test-model",
        .tenant_id = "default",
        .instance_id = std::move(instance_id),
        .block_size = 16,
        .dp_rank = rank,
    };
    EXPECT_EQ(prefixindex::ResolveHashProfile(
                  {.strategy = sglang ? "sglang" : "vllm_v1",
                   .algorithm = sglang ? "sha256_raw" : "sha256_cbor",
                   .python_hash_seed = "0",
                   .index_projection = sglang ? "first64_be" : "low64_be"},
                  &service.hash_profile),
              "");
    return {std::move(service), std::move(http_origin)};
}

TEST(EngineVersion, UsesEngineRoutesAndCachesOneProbeForSharedOrigin) {
    std::atomic<int> vllm_requests{0};
    std::atomic<int> sglang_requests{0};
    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/version", [&](coro_http_request&, coro_http_response& response) {
            ++vllm_requests;
            response.set_status_and_content(
                status_type::ok, R"({"version":"0.31.0.dev7+ascend"})");
        });
    server.set_http_handler<coro_http::GET>(
        "/server_info", [&](coro_http_request&, coro_http_response& response) {
            ++sglang_requests;
            response.set_status_and_content(
                status_type::ok,
                R"({"internal_states":[],"version":"0.5.22"})");
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());
    const std::vector configs{
        Engine("vllm", PublisherKind::kVllm, 5551, origin),
        Engine("vllm", PublisherKind::kVllm, 5552, origin + "/", 1),
        Engine("sglang", PublisherKind::kSglang, 5553, origin),
    };
    EventManager manager(
        {configs[0].service, configs[1].service, configs[2].service}, 0, 0);
    manager.Start(ProbeEngineVersions(configs));
    for (int rank = 0; rank < 2; ++rank) {
        const auto version = manager.GetEngineVersion("vllm", "default", rank);
        ASSERT_TRUE(version);
        EXPECT_EQ(version->source, EngineVersionSource::kDetected);
        EXPECT_EQ(version->effective_version, "0.31.0.dev7+ascend");
        EXPECT_EQ(version->release, (std::array<uint32_t, 3>{0, 31, 0}));
    }
    const auto sglang = manager.GetEngineVersion("sglang", "default", 0);
    ASSERT_TRUE(sglang);
    EXPECT_EQ(sglang->source, EngineVersionSource::kDetected);
    EXPECT_EQ(sglang->effective_version, "0.5.22");
    EXPECT_EQ(vllm_requests.load(), 1);
    EXPECT_EQ(sglang_requests.load(), 1);

    // Version metadata belongs to the active subscription, not the ID forever.
    auto& service = manager.GetService();
    ASSERT_TRUE(service.Unregister("vllm", "default", 0));
    EXPECT_FALSE(manager.GetEngineVersion("vllm", "default", 0));
    ASSERT_TRUE(service.Register(configs[0].service));
    const auto registered = manager.GetEngineVersion("vllm", "default", 0);
    ASSERT_TRUE(registered);
    EXPECT_EQ(registered->source, EngineVersionSource::kNotConfigured);
    EXPECT_EQ(vllm_requests.load(), 1);
}

TEST(EngineVersion, ProbeTimeoutDoesNotPreventSubscriptions) {
    std::atomic<bool> request_received{false};
    std::promise<void> release_response;
    auto response_ready = release_response.get_future();
    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/version", [&](coro_http_request&, coro_http_response& response) {
            request_received = true;
            // A bounded wait ensures the fixture cannot hang on a failure.
            response_ready.wait_for(5s);
            response.set_status_and_content(status_type::ok,
                                            R"({"version":"0.31.0"})");
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());
    const std::vector configs{
        Engine("slow", PublisherKind::kVllm, 5551, origin),
        Engine("legacy", PublisherKind::kSglang, 5552, std::nullopt),
        Engine("store", PublisherKind::kMooncake, 5553, origin),
    };
    const auto snapshot = ProbeEngineVersions(configs, 1000ms);
    release_response.set_value();
    EXPECT_TRUE(request_received.load());
    EXPECT_EQ(snapshot.size(), 1u);

    EventManager manager(
        {configs[0].service, configs[1].service, configs[2].service}, 0, 0);
    manager.Start(snapshot);
    EXPECT_EQ(manager.GetService().ListServices().size(), configs.size());
    const auto slow = manager.GetEngineVersion("slow", "default", 0);
    ASSERT_TRUE(slow);
    EXPECT_EQ(slow->source, EngineVersionSource::kProbeFailed);
    EXPECT_EQ(slow->effective_version, "0.29.0");
    const auto legacy = manager.GetEngineVersion("legacy", "default", 0);
    ASSERT_TRUE(legacy);
    EXPECT_EQ(legacy->source, EngineVersionSource::kNotConfigured);
    EXPECT_EQ(legacy->effective_version, "0.5.21");
    EXPECT_FALSE(manager.GetEngineVersion("store", "default", 0));
}

// The detected vLLM version picks the context's cache_salt encoding; an
// engine registered later without a detected version keeps it.
TEST(EngineVersion, DetectedVllmVersionSelectsTaggedExtraKeys) {
    const auto startup =
        Engine("startup", PublisherKind::kVllm, 5561, std::nullopt);
    const auto runtime =
        Engine("runtime", PublisherKind::kVllm, 5562, std::nullopt);
    const prefixindex::ContextKey context{.tenant_id = "default",
                                          .model_name = "vllm-test-model",
                                          .lora_name = "",
                                          .block_size = 16};
    struct Case {
        const char* version;
        std::array<uint32_t, 3> release;
        prefixindex::VllmExtraKeyFormat expected;
    };
    constexpr auto kUntagged = prefixindex::VllmExtraKeyFormat::kUntagged;
    constexpr auto kTagged = prefixindex::VllmExtraKeyFormat::kTagged;
    // vLLM 0.31.0rc1 and rc2 still hash the bare salt; rc3 hashes the tuple.
    const Case cases[] = {
        {"0.30.2", {0, 30, 2}, kUntagged},
        {"0.31.0.dev7+ascend", {0, 31, 0}, kUntagged},
        {"0.31.0rc1", {0, 31, 0}, kUntagged},
        {"0.31.0rc2", {0, 31, 0}, kUntagged},
        {"0.31.0rc3", {0, 31, 0}, kTagged},
        {"0.31.0", {0, 31, 0}, kTagged},
    };
    for (const Case& test_case : cases) {
        SCOPED_TRACE(test_case.version);
        EventManager manager({startup.service}, 0, 0);
        manager.Start({{{MakeServiceKey("startup", "default", 0),
                         startup.service.endpoint, PublisherKind::kVllm},
                        {test_case.version, test_case.release,
                         EngineVersionSource::kDetected}}});
        ASSERT_TRUE(manager.GetService().Register(runtime.service));
        EXPECT_EQ(prefixindex::PrefixCacheTableTestPeer::Snapshot(
                      *manager.GetIndexer())
                      .contexts.at(context)
                      .extra_key_format,
                  test_case.expected);
    }
}

TEST(EngineVersion, RejectsInvalidAddressAndInvalidVersionResponse) {
    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/server_info", [](coro_http_request&, coro_http_response& response) {
            response.set_status_and_content(status_type::ok,
                                            R"({"version":"unknown"})");
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());
    const std::vector configs{
        Engine("invalid-origin", PublisherKind::kVllm, 5551,
               origin + "/version"),
        Engine("invalid-response", PublisherKind::kSglang, 5552, origin),
    };
    const auto versions = ProbeEngineVersions(configs);
    ASSERT_EQ(versions.size(), configs.size());
    for (const auto& [key, version] : versions) {
        SCOPED_TRACE(key.service_key);
        EXPECT_EQ(version.source, EngineVersionSource::kProbeFailed);
    }
}

TEST(EngineVersion,
     ParseVllmMetricsLineHandlesQuotedDictsOpenMetricsAndMultiEngine) {
    VllmMetricsInfo info;
    EXPECT_FALSE(ParseVllmMetricsLine("# HELP vllm:cache_config_info", &info));
    EXPECT_FALSE(ParseVllmMetricsLine(
        "vllm:num_requests_running{engine=\"0\"} 1", &info));
    EXPECT_FALSE(info.mamba_cache_mode.has_value());

    // Python dict inside double quotes containing commas, equals, escaped
    // quotes, and backslashes must not confuse label splitting.
    const std::string line_engine0 =
        R"(vllm:cache_config_info{block_size="16",enable_prefix_caching="True",)"
        R"(kv_offloading_config="{'a': 1, 'b': \"k=v,x\\y\"}",)"
        R"(prefix_caching_hash_algo="sha256_cbor",mamba_cache_mode="align",)"
        R"(engine="0"} 1.0)";
    ASSERT_TRUE(ParseVllmMetricsLine(line_engine0, &info));
    EXPECT_EQ(info.mamba_cache_mode, std::optional<std::string>("align"));
    EXPECT_EQ(info.enable_prefix_caching, std::optional<bool>(true));
    EXPECT_EQ(info.block_size, std::optional<int64_t>(16));
    EXPECT_EQ(info.prefix_caching_hash_algo,
              std::optional<std::string>("sha256_cbor"));
    EXPECT_FALSE(info.any_non_align_mamba);

    // A second engine series using OpenMetrics underscore naming and non-align
    // mode flips any_non_align_mamba and keeps it sticky even if a later engine
    // reports "align".
    const std::string line_engine1 =
        R"(vllm_cache_config_info{engine="1",mamba_cache_mode="none"} 1)";
    ASSERT_TRUE(ParseVllmMetricsLine(line_engine1, &info));
    EXPECT_TRUE(info.any_non_align_mamba);
    EXPECT_EQ(info.mamba_cache_mode, std::optional<std::string>("none"));

    const std::string line_engine2 =
        R"(vllm:cache_config_info{engine="2",mamba_cache_mode="align"} 1)";
    ASSERT_TRUE(ParseVllmMetricsLine(line_engine2, &info));
    EXPECT_TRUE(info.any_non_align_mamba);
    EXPECT_EQ(info.mamba_cache_mode, std::optional<std::string>("none"));
}

TEST(EngineVersion, ProbeEnginesStreamsLargeVllmMetricsOver1MiB) {
    // Build a >1.5 MiB Prometheus payload preceding vllm:cache_config_info to
    // prove /metrics streaming does not inherit the 1 MiB response cap.
    std::string large_metrics;
    large_metrics.reserve(1600 * 1024);
    const std::string filler(100, 'x');
    for (int i = 0; i < 12000; ++i) {
        large_metrics += "vllm:time_to_first_token_seconds_bucket{le=\"";
        large_metrics += std::to_string(i);
        large_metrics += "\",model=\"" + filler + "\"} 0\n";
    }
    ASSERT_GT(large_metrics.size(), 1024u * 1024u);
    large_metrics +=
        "vllm:cache_config_info{engine=\"0\",block_size=\"16\","
        "mamba_cache_mode=\"align\",enable_prefix_caching=\"True\"} 1\n";

    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/version", [](coro_http_request&, coro_http_response& response) {
            response.set_status_and_content(status_type::ok,
                                            R"({"version":"0.31.0"})");
        });
    server.set_http_handler<coro_http::GET>(
        "/metrics", [&](coro_http_request&, coro_http_response& response) {
            response.set_status_and_content(status_type::ok, large_metrics);
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());
    const std::vector configs{
        Engine("vllm-large-metrics", PublisherKind::kVllm, 5571, origin),
    };

    const auto snapshot = ProbeEngines(configs);
    ASSERT_EQ(snapshot.size(), 1u);
    const auto& probe = snapshot.begin()->second;
    EXPECT_EQ(probe.version.source, EngineVersionSource::kDetected);
    EXPECT_EQ(probe.version.effective_version, "0.31.0");
    ASSERT_TRUE(probe.vllm_metrics.has_value());
    EXPECT_EQ(probe.vllm_metrics->mamba_cache_mode,
              std::optional<std::string>("align"));
    EXPECT_FALSE(probe.vllm_metrics->any_non_align_mamba);
    EXPECT_EQ(probe.vllm_metrics->block_size, std::optional<int64_t>(16));
}

TEST(EngineVersion, ProbeSingleEngineDetectsNonAlignMambaMode) {
    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/version", [](coro_http_request&, coro_http_response& response) {
            response.set_status_and_content(status_type::ok,
                                            R"({"version":"0.31.0"})");
        });
    server.set_http_handler<coro_http::GET>(
        "/metrics", [](coro_http_request&, coro_http_response& response) {
            response.set_status_and_content(
                status_type::ok,
                "vllm:cache_config_info{engine=\"0\","
                "mamba_cache_mode=\"align\"} 1\n"
                "vllm:cache_config_info{engine=\"1\","
                "mamba_cache_mode=\"all\"} 1\n");
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());
    const auto svc =
        Engine("vllm-non-align", PublisherKind::kVllm, 5572, origin).service;

    const auto probe = ProbeSingleEngine(svc, origin);
    EXPECT_EQ(probe.version.source, EngineVersionSource::kDetected);
    ASSERT_TRUE(probe.vllm_metrics.has_value());
    EXPECT_TRUE(probe.vllm_metrics->any_non_align_mamba);
    EXPECT_EQ(probe.vllm_metrics->mamba_cache_mode,
              std::optional<std::string>("all"));
}

TEST(EngineVersion, ParseSglangServerInfoCoversScenariosS0ThroughS5) {
    const auto svc =
        Engine("sg", PublisherKind::kSglang, 5580, std::nullopt).service;

    auto parse = [&](std::string_view json) {
        EngineVersionInfo ver{};
        SglangServerMetadata meta{};
        EXPECT_EQ(ParseSglangServerInfo(json, svc, &ver, &meta), "");
        EXPECT_EQ(ver.source, EngineVersionSource::kDetected);
        return meta;
    };

    // S0: disable_radix_cache or page_size mismatch fail-closes immediately.
    {
        const auto disabled = parse(
            R"({"version":"0.5.22","page_size":16,"disable_radix_cache":true})");
        EXPECT_TRUE(disabled.disable_radix_cache);
        EXPECT_TRUE(disabled.fail_closed_reason.has_value());

        const auto mismatched =
            parse(R"({"version":"0.5.22","page_size":32})");
        EXPECT_EQ(mismatched.page_size, std::optional<int64_t>(32));
        EXPECT_TRUE(mismatched.fail_closed_reason.has_value());
    }

    // S1: Multi-pool hicache_object_layout with duplicate PP pool merging,
    // policy-differing pool disambiguation, empty suffix "" alongside "_0_swa",
    // empty & trailing-underscore key_prefix, sglang_extra_key, block_groups,
    // and supernode_domain.
    {
        const auto meta = parse(R"({
            "version": "0.5.22",
            "page_size": 16,
            "supernode_domain": "sn-cluster-1",
            "hicache_object_layout": {
                "enabled": true,
                "backend": "mooncake",
                "page_size": 16,
                "hicache_object_layout": {
                    "key_prefix": "ns_stage_",
                    "extra_key": "adapter-x",
                    "pools": [
                        {"pool": "kv", "suffixes": [""], "hit_policy": "all_pages"},
                        {"pool": "kv", "suffixes": ["_pp1_k"], "hit_policy": "all_pages"},
                        {"pool": "mamba", "suffixes": ["_0_mamba"], "hit_policy": "trailing_pages", "trailing_pages": 1},
                        {"pool": "swa", "suffixes": ["_0_swa"], "hit_policy": "trailing_pages", "trailing_pages": 3},
                        {"pool": "swa", "suffixes": ["_1_swa"], "hit_policy": "trailing_pages", "trailing_pages": 2},
                        {"pool": "c4", "suffixes": ["_c4"], "hit_policy": "block_groups"}
                    ]
                }
            }
        })");
        EXPECT_FALSE(meta.fail_closed_reason.has_value());
        ASSERT_TRUE(meta.l3_layout.has_value());
        const auto& src = *meta.l3_layout;
        EXPECT_EQ(src.source, prefixindex::LayoutSource::kSglang);
        EXPECT_FALSE(src.dynamic_groups_allowed);
        EXPECT_TRUE(src.groups.empty());  // L3-only mode
        EXPECT_EQ(src.hash_domain, prefixindex::HashDomain::kSglangStorage);
        EXPECT_EQ(src.storage_domain, "sn-cluster-1");
        EXPECT_EQ(src.readable_domains,
                  (std::set<std::string>{"sn-cluster-1"}));
        ASSERT_NE(src.layout, nullptr);
        EXPECT_EQ(src.layout->hash_domains,
                  (std::vector<prefixindex::HashDomain>{
                      prefixindex::HashDomain::kSglangStorage}));
        EXPECT_EQ(src.layout->sglang_extra_key,
                  std::optional<std::string>("adapter-x"));
        // 2 "kv" PP pools merged into 1; 2 "swa" pools with different
        // trailing_pages disambiguated as "swa" and "swa#4".
        ASSERT_EQ(src.layout->groups.size(), 5u);
        EXPECT_EQ(src.layout->groups[0].id, "kv");
        EXPECT_EQ(src.layout->groups[0].match, prefixindex::MatchPolicy::kDense);
        EXPECT_EQ(src.layout->groups[0].parts,
                  (std::vector<std::string>{"default", "_pp1_k"}));
        EXPECT_EQ(src.layout->groups[1].id, "mamba");
        EXPECT_EQ(src.layout->groups[1].match,
                  prefixindex::MatchPolicy::kCheckpoint);
        EXPECT_EQ(src.layout->groups[2].id, "swa");
        EXPECT_EQ(src.layout->groups[2].match,
                  prefixindex::MatchPolicy::kWindow);
        EXPECT_EQ(src.layout->groups[2].trailing_blocks, 3);
        EXPECT_EQ(src.layout->groups[3].id, "swa#4");
        EXPECT_EQ(src.layout->groups[3].trailing_blocks, 2);
        EXPECT_EQ(src.layout->groups[4].id, "c4");
        EXPECT_FALSE(src.layout->groups[4].required);
        // Trailing '_' stripped from key_prefix; empty suffix preserved in rule.
        ASSERT_EQ(src.objects.size(), 6u);
        EXPECT_EQ(src.objects[0].key_prefix, "ns_stage");
        EXPECT_EQ(src.objects[0].key_suffix, "");
        EXPECT_EQ(src.objects[3].key_suffix, "_0_swa");
    }

    // S1 with empty key_prefix keeps rule.key_prefix == "".
    {
        const auto meta = parse(R"({
            "version": "0.5.22",
            "page_size": 16,
            "hicache_object_layout": {
                "enabled": true,
                "backend": "mooncake",
                "key_prefix": "",
                "pools": [
                    {"pool": "kv", "suffixes": [""], "hit_policy": "all_pages"},
                    {"pool": "swa", "suffixes": ["_0_swa"], "hit_policy": "trailing_pages", "trailing_pages": 2}
                ]
            }
        })");
        ASSERT_TRUE(meta.l3_layout.has_value());
        EXPECT_EQ(meta.l3_layout->storage_domain, "context-default");
        ASSERT_EQ(meta.l3_layout->objects.size(), 2u);
        EXPECT_EQ(meta.l3_layout->objects[0].key_prefix, "");
        EXPECT_EQ(meta.l3_layout->objects[0].key_suffix, "");
        EXPECT_EQ(meta.l3_layout->objects[1].key_suffix, "_0_swa");
    }

    // S1 fail-closed edge cases: unknown hit_policy, non-positive
    // trailing_pages, duplicate suffix across pools, zero required pools.
    for (const char* bad_s1 : {
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","pools":[{"pool":"kv","suffixes":["_k"],"hit_policy":"unknown"}]}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","pools":[{"pool":"swa","suffixes":["_swa"],"hit_policy":"trailing_pages","trailing_pages":0}]}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","pools":[{"pool":"kv","suffixes":["_dup"],"hit_policy":"all_pages"},{"pool":"swa","suffixes":["_dup"],"hit_policy":"trailing_pages","trailing_pages":2}]}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","pools":[{"pool":"c4","suffixes":["_c4"],"hit_policy":"block_groups"}]}})",
         }) {
        SCOPED_TRACE(bad_s1);
        const auto meta = parse(bad_s1);
        EXPECT_FALSE(meta.l3_layout.has_value());
        EXPECT_TRUE(meta.fail_closed_reason.has_value());
    }

    // S2: Ordinary single "kv" all_pages pool or benign disabled reason stays
    // on ordinary fast path (l3_layout == nullopt, fail_closed_reason == nullopt).
    for (const char* ordinary : {
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","pools":[{"pool":"kv","suffixes":["_0_k","_0_v"],"hit_policy":"all_pages"}]}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":false,"reason":"Hierarchical cache is disabled"}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":false,"reason":"HiCache controller is not attached"}})",
             R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":false,"reason":"Mooncake storage is not attached"}})",
         }) {
        SCOPED_TRACE(ordinary);
        const auto meta = parse(ordinary);
        EXPECT_FALSE(meta.l3_layout.has_value());
        EXPECT_FALSE(meta.fail_closed_reason.has_value());
    }

    // S3: Hybrid SWA / Window reported in internal_states.memory_usage without
    // verified L3 layout -> fail-closed.
    for (const char* swa_json : {
             R"({"version":"0.5.22","page_size":16,"internal_states":[{"memory_usage":{"token_capacity":4096,"token_capacity_swa":1024}}],"hicache_object_layout":{"enabled":false,"reason":"Hierarchical cache is disabled"}})",
             R"({"version":"0.5.22","page_size":16,"internal_states":[{"memory_usage":{"token_capacity":4096,"token_capacity_window":{"0":1024}}}]})",
         }) {
        SCOPED_TRACE(swa_json);
        const auto meta = parse(swa_json);
        EXPECT_TRUE(meta.is_hybrid_swa);
        EXPECT_TRUE(meta.fail_closed_reason.has_value());
    }

    // S4: enabled=false with non-benign reason -> fail-closed.
    {
        const auto meta = parse(
            R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":false,"reason":"Incomplete pipeline-parallel stage layouts"}})");
        EXPECT_TRUE(meta.fail_closed_reason.has_value());
    }

    // S5: Forward-compatible is_hybrid_ssm / token_capacity_mamba without L3
    // layout -> fail-closed.
    for (const char* ssm_json : {
             R"({"version":"0.5.22","page_size":16,"is_hybrid_ssm":true,"hicache_object_layout":{"enabled":false,"reason":"Hierarchical cache is disabled"}})",
             R"({"version":"0.5.22","page_size":16,"internal_states":[{"memory_usage":{"token_capacity":4096,"token_capacity_mamba":2048}}]})",
         }) {
        SCOPED_TRACE(ssm_json);
        const auto meta = parse(ssm_json);
        EXPECT_TRUE(meta.is_hybrid_ssm);
        EXPECT_TRUE(meta.fail_closed_reason.has_value());
    }
}

bool WaitUntilWithYield(std::chrono::milliseconds timeout, auto&& predicate) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::yield();
    }
    return predicate();
}

TEST(EngineVersion, SglangColdStartAsyncRetryActivatesOrdinaryAndHybrid) {
    for (const bool hybrid_response : {false, true}) {
        SCOPED_TRACE(hybrid_response ? "hybrid_S1" : "ordinary_S2");
        std::mutex mu;
        std::condition_variable cv;
        int requests = 0;
        bool release_retry = false;

        coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
        server.set_http_handler<coro_http::GET>(
            "/server_info", [&](coro_http_request&, coro_http_response& resp) {
                int req_no = 0;
                {
                    std::unique_lock lock(mu);
                    req_no = ++requests;
                    cv.notify_all();
                    if (req_no >= 2) {
                        cv.wait_for(lock, 5s, [&] { return release_retry; });
                    }
                }
                if (req_no == 1) {
                    resp.set_status_and_content(status_type::service_unavailable,
                                                "warming up");
                    return;
                }
                if (!hybrid_response) {
                    resp.set_status_and_content(
                        status_type::ok,
                        R"({"version":"0.5.22","page_size":16,"internal_states":[]})");
                } else {
                    resp.set_status_and_content(
                        status_type::ok,
                        R"({"version":"0.5.22","page_size":16,"hicache_object_layout":{"enabled":true,"backend":"mooncake","key_prefix":"","pools":[{"pool":"kv","suffixes":[""],"hit_policy":"all_pages"},{"pool":"mamba","suffixes":["_0_mamba"],"hit_policy":"trailing_pages","trailing_pages":1}]}})");
                }
            });
        auto server_result = server.async_start();
        ASSERT_NE(server.port(), 0);
        const auto origin = "http://127.0.0.1:" + std::to_string(server.port());

        EventManager manager({}, 0, 0);
        EventManagerTestPeer::SetProbeRetrySchedule(
            manager, {1ms, 1ms, 1ms, 1ms}, 500ms);

        auto svc =
            Engine("sg-cold", PublisherKind::kSglang, 5591, origin).service;
        const prefixindex::ContextKey ctx{"default", svc.model_name, "", 16};
        ASSERT_TRUE(
            manager.GetService().RegisterWithMetadata(svc, origin).has_value());

        // Initial probe got 503 -> sglang_probe_pending gates Query to 0
        // without allocating hybrid prematurely.
        EXPECT_TRUE(prefixindex::PrefixCacheTableTestPeer::SglangProbePending(
            *manager.GetIndexer(), ctx));
        EXPECT_FALSE(prefixindex::PrefixCacheTableTestPeer::IsHybrid(
            *manager.GetIndexer(), ctx));

        std::vector<int32_t> tokens(16);
        std::iota(tokens.begin(), tokens.end(), 1);
        std::string err;
        auto strategy = prefixindex::CreateHashStrategy(svc.hash_profile, &err);
        ASSERT_NE(strategy, nullptr) << err;
        std::vector<prefixindex::HashBlock> hashes;
        ASSERT_EQ(strategy->Compute(ctx, tokens, std::nullopt, &hashes), "");
        ASSERT_EQ(manager.GetIndexer()->StoreEngine(
                      {.context = ctx,
                       .prefixes = {hashes[0].projected},
                       .owner = {svc.endpoint, svc.instance_id, 0},
                       .effective_block_size = 16}),
                  "");
        // Pending gate hides hits until /server_info confirms the layout.
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, tokens).at("sg-cold").device,
                  0);

        // Wait for background retry request #2 to arrive, then release it.
        {
            std::unique_lock lock(mu);
            ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return requests >= 2; }));
            release_retry = true;
        }
        cv.notify_all();

        ASSERT_TRUE(WaitUntilWithYield(5s, [&] {
            return !prefixindex::PrefixCacheTableTestPeer::SglangProbePending(
                *manager.GetIndexer(), ctx);
        }));

        const auto ver = manager.GetEngineVersion("sg-cold", "default", 0);
        ASSERT_TRUE(ver.has_value());
        EXPECT_EQ(ver->source, EngineVersionSource::kDetected);
        EXPECT_EQ(ver->effective_version, "0.5.22");
        if (!hybrid_response) {
            EXPECT_FALSE(prefixindex::PrefixCacheTableTestPeer::IsHybrid(
                *manager.GetIndexer(), ctx));
            EXPECT_EQ(
                manager.GetIndexer()->Query(ctx, tokens).at("sg-cold").device,
                16);
        } else {
            EXPECT_TRUE(prefixindex::PrefixCacheTableTestPeer::IsHybrid(
                *manager.GetIndexer(), ctx));
            // L3-only hybrid mode does not serve L1 device hits.
            EXPECT_EQ(
                manager.GetIndexer()->Query(ctx, tokens).at("sg-cold").device,
                0);
        }
        manager.Stop();
    }
}

TEST(EngineVersion, ColdStartRetryCancelledImmediatelyOnStopAndUnregister) {
    coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
    server.set_http_handler<coro_http::GET>(
        "/server_info", [](coro_http_request&, coro_http_response& resp) {
            resp.set_status_and_content(status_type::service_unavailable,
                                        "not ready");
        });
    auto server_result = server.async_start();
    ASSERT_NE(server.port(), 0);
    const auto origin = "http://127.0.0.1:" + std::to_string(server.port());

    // 1. Stop() wakes the 30-second backoff timer immediately via stop_token.
    {
        EventManager manager({}, 0, 0);
        EventManagerTestPeer::SetProbeRetrySchedule(manager, {30000ms}, 500ms);
        auto svc =
            Engine("sg-stop", PublisherKind::kSglang, 5592, origin).service;
        ASSERT_TRUE(
            manager.GetService().RegisterWithMetadata(svc, origin).has_value());
        const auto start = std::chrono::steady_clock::now();
        manager.Stop();
        const auto elapsed = std::chrono::steady_clock::now() - start;
        EXPECT_LT(elapsed, 2000ms);
    }

    // 2. Unregister cancels pending retries cleanly and Stop() finishes fast.
    {
        EventManager manager({}, 0, 0);
        EventManagerTestPeer::SetProbeRetrySchedule(manager, {30000ms}, 500ms);
        auto svc =
            Engine("sg-unreg", PublisherKind::kSglang, 5593, origin).service;
        ASSERT_TRUE(
            manager.GetService().RegisterWithMetadata(svc, origin).has_value());
        const auto start = std::chrono::steady_clock::now();
        ASSERT_TRUE(
            manager.GetService().Unregister("sg-unreg", "default", 0).has_value());
        manager.Stop();
        const auto elapsed = std::chrono::steady_clock::now() - start;
        EXPECT_LT(elapsed, 2000ms);
    }
}

TEST(EngineVersion, ColdStartRetryExhaustionRespectsRequireSglangServerInfo) {
    for (const bool require_info : {false, true}) {
        SCOPED_TRACE(require_info ? "strict" : "permissive");
        std::atomic<int> attempts{0};
        coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
        server.set_http_handler<coro_http::GET>(
            "/server_info", [&](coro_http_request&, coro_http_response& resp) {
                ++attempts;
                resp.set_status_and_content(status_type::service_unavailable,
                                            "down");
            });
        auto server_result = server.async_start();
        ASSERT_NE(server.port(), 0);
        const auto origin = "http://127.0.0.1:" + std::to_string(server.port());

        ConductorRuntimeOptions opts;
        opts.require_sglang_server_info = require_info;
        EventManager manager({}, 0, 0, prefixindex::kDefaultMaxBlocks, opts);
        EventManagerTestPeer::SetProbeRetrySchedule(manager, {1ms, 1ms}, 500ms);

        auto svc =
            Engine("sg-exhaust", PublisherKind::kSglang, 5594, origin).service;
        const prefixindex::ContextKey ctx{"default", svc.model_name, "", 16};
        ASSERT_TRUE(
            manager.GetService().RegisterWithMetadata(svc, origin).has_value());

        ASSERT_TRUE(WaitUntilWithYield(5s, [&] {
            return !prefixindex::PrefixCacheTableTestPeer::SglangProbePending(
                *manager.GetIndexer(), ctx);
        }));
        EXPECT_GE(attempts.load(), 3);  // 1 initial + 2 retries
        if (!require_info) {
            EXPECT_FALSE(prefixindex::PrefixCacheTableTestPeer::IsHybrid(
                *manager.GetIndexer(), ctx));
            EXPECT_TRUE(prefixindex::PrefixCacheTableTestPeer::UnavailableReason(
                            *manager.GetIndexer(), ctx)
                            .empty());
        } else {
            EXPECT_TRUE(prefixindex::PrefixCacheTableTestPeer::IsHybrid(
                *manager.GetIndexer(), ctx));
            EXPECT_FALSE(
                prefixindex::PrefixCacheTableTestPeer::UnavailableReason(
                    *manager.GetIndexer(), ctx)
                    .empty());
        }
        manager.Stop();
    }
}

}  // namespace
}  // namespace mooncake::conductor::kvevent
