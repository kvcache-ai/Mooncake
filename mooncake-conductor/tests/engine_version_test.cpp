#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_server.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "conductor/kvevent/conductor_service.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/engine_version.h"
#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/hash_strategy.h"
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
        Engine("memcache-store", PublisherKind::kMemcache, 5554, origin),
    };
    const auto snapshot = ProbeEngineVersions(configs, 1000ms);
    release_response.set_value();
    EXPECT_TRUE(request_received.load());
    EXPECT_EQ(snapshot.size(), 1u);

    EventManager manager({configs[0].service, configs[1].service,
                          configs[2].service, configs[3].service},
                         0, 0);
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
    EXPECT_FALSE(manager.GetEngineVersion("memcache-store", "default", 0));
    EXPECT_FALSE(DefaultEngineVersion(PublisherKind::kMemcache).has_value());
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

}  // namespace
}  // namespace mooncake::conductor::kvevent
