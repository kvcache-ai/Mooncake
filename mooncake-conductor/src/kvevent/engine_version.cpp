#include "conductor/kvevent/engine_version.h"

#include <curl/curl.h>
#include <glog/logging.h>
#include <json/json.h>

#include <algorithm>
#include <atomic>
#include <exception>
#include <memory>
#include <regex>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "conductor/kvevent/config.h"
#include "conductor/kvevent/event_manager.h"
#include "integer_parser.h"

namespace mooncake::conductor::kvevent {
namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
using common::PublisherKind;

constexpr size_t kMaxParallelProbes = 4;
constexpr size_t kMaxResponseBytes = 1024 * 1024;
constexpr auto kConnectTimeout = 500ms;
constexpr auto kRequestTimeout = 1000ms;

// Probe only the explicitly configured origin (no credentials, path, proxy,
// redirect or protocol inferred from a KV publisher).
std::optional<std::string> NormalizeBaseUrl(std::string_view url) {
    const size_t scheme_size = url.starts_with("http://")    ? 7
                               : url.starts_with("https://") ? 8
                                                             : 0;
    if (scheme_size == 0 || url.size() > 2048) return std::nullopt;
    if (url.ends_with('/')) url.remove_suffix(1);
    if (url.size() <= scheme_size ||
        url.substr(scheme_size)
                .find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                                   "abcdefghijklmnopqrstuvwxyz"
                                   "0123456789.-_:[]") !=
            std::string_view::npos) {
        return std::nullopt;
    }
    return std::string(url);
}

std::optional<EngineVersionInfo> ParseVersion(std::string_view body) {
    Json::CharReaderBuilder builder;
    builder["allowComments"] = false;
    builder["collectComments"] = false;
    builder["failIfExtra"] = true;
    builder["rejectDupKeys"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    Json::Value object;
    if (body.empty() ||
        !reader->parse(body.data(), body.data() + body.size(), &object,
                       nullptr) ||
        !object.isObject() || !object["version"].isString()) {
        return std::nullopt;
    }

    std::string version = object["version"].asString();
    if (version.size() > 128) return std::nullopt;
    // vLLM and SGLang report Python package versions. Preserve their usual
    // prerelease/post/dev suffixes and local build labels verbatim.
    static const std::regex kPackageVersion(
        R"(v?([0-9]+)\.([0-9]+)\.([0-9]+)(?:(?:a|b|rc)[0-9]+)?)"
        R"((?:\.post[0-9]+)?(?:\.dev[0-9]+)?(?:\+[a-zA-Z0-9]+(?:[._-][a-zA-Z0-9]+)*)?)");
    std::smatch match;
    if (!std::regex_match(version, match, kPackageVersion)) return std::nullopt;
    std::array<uint32_t, 3> release{};
    for (size_t i = 0; i < release.size(); ++i) {
        auto component = TryParseInteger<uint32_t>(match[i + 1].str());
        if (!component) return std::nullopt;
        release[i] = *component;
    }
    return EngineVersionInfo{std::move(version), release,
                             EngineVersionSource::kDetected};
}

struct ResponseBody {
    std::string text;
    bool too_large = false;
};

size_t AppendResponse(char* data, size_t size, size_t count,
                      void* context) noexcept {
    auto& response = *static_cast<ResponseBody*>(context);
    if (size != 0 &&
        count > (kMaxResponseBytes - response.text.size()) / size) {
        response.too_large = true;
        return 0;
    }
    const size_t bytes = size * count;
    try {
        response.text.append(data, bytes);
        return bytes;
    } catch (...) {
        return 0;
    }
}

struct ProbeResult {
    std::optional<EngineVersionInfo> version = std::nullopt;
    std::string error = {};
};

// With NOSIGNAL, libcurl only guarantees DNS timeouts when built with an
// asynchronous resolver. Fail the optional discovery rather than risk an
// unbounded delay before Conductor starts listening.
const char* CurlStartupError() {
    struct CurlRuntime {
        CURLcode status = curl_global_init(CURL_GLOBAL_DEFAULT);
        ~CurlRuntime() {
            if (status == CURLE_OK) curl_global_cleanup();
        }
    };
    static const CurlRuntime runtime;
    if (runtime.status != CURLE_OK) return "could not initialize libcurl";
    const auto* info = curl_version_info(CURLVERSION_NOW);
    if (info == nullptr || (info->features & CURL_VERSION_ASYNCHDNS) == 0) {
        return "startup discovery requires libcurl with asynchronous DNS";
    }
    return nullptr;
}

ProbeResult Probe(std::string_view base_url, PublisherKind kind,
                  std::chrono::milliseconds timeout) {
    ResponseBody body;
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(),
                                                             curl_easy_cleanup);
    if (!curl) return {.error = "could not create the HTTP client"};

    std::string url(base_url);
    url += kind == PublisherKind::kSglang ? "/server_info" : "/version";
    if (curl_easy_setopt(curl.get(), CURLOPT_URL, url.c_str()) != CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_PROXY, "") != CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_FOLLOWLOCATION, 0L) != CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L) != CURLE_OK ||
        curl_easy_setopt(
            curl.get(), CURLOPT_CONNECTTIMEOUT_MS,
            static_cast<long>(std::min(timeout, kConnectTimeout).count())) !=
            CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT_MS,
                         static_cast<long>(timeout.count())) != CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_WRITEFUNCTION, AppendResponse) !=
            CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_WRITEDATA, &body) != CURLE_OK ||
        curl_easy_setopt(curl.get(), CURLOPT_MAXFILESIZE_LARGE,
                         static_cast<curl_off_t>(kMaxResponseBytes)) !=
            CURLE_OK) {
        return {.error = "could not configure the HTTP client"};
    }

    const CURLcode status = curl_easy_perform(curl.get());
    if (body.too_large || status == CURLE_FILESIZE_EXCEEDED) {
        return {.error = "HTTP response exceeds the size limit"};
    }
    if (status != CURLE_OK) return {.error = curl_easy_strerror(status)};
    long http_status = 0;
    curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &http_status);
    if (http_status != 200) {
        return {.error = "HTTP status " + std::to_string(http_status)};
    }
    auto version = ParseVersion(body.text);
    if (!version) return {.error = "response has no valid version"};
    return {.version = std::move(version)};
}

struct ProbeJob {
    PublisherKind kind;
    std::string base_url;
    ProbeResult result;
};

void RunProbes(std::vector<ProbeJob>& jobs, Clock::time_point deadline) {
    if (jobs.empty()) return;
    if (const char* error = CurlStartupError()) {
        for (auto& job : jobs) job.result.error = error;
        return;
    }

    std::atomic<size_t> next{0};
    const auto worker = [&] {
        for (size_t i = next.fetch_add(1, std::memory_order_relaxed);
             i < jobs.size();
             i = next.fetch_add(1, std::memory_order_relaxed)) {
            const auto remaining =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - Clock::now());
            auto& job = jobs[i];
            if (remaining <= 0ms) {
                job.result.error = "startup probe budget exhausted";
                continue;
            }
            try {
                job.result = Probe(job.base_url, job.kind,
                                   std::min(remaining, kRequestTimeout));
            } catch (const std::exception&) {
                // A parser exception must not escape the probe thread and
                // prevent the other services from subscribing.
                job.result.error =
                    "could not process the engine version response";
            }
        }
    };
    std::vector<std::jthread> workers;
    for (size_t i = 1; i < std::min(jobs.size(), kMaxParallelProbes); ++i) {
        try {
            workers.emplace_back(worker);
        } catch (const std::system_error&) {
            LOG(WARNING)
                << "Could not start another engine version probe worker; "
                   "continuing with the available workers";
            break;
        }
    }
    worker();
}

}  // namespace

std::optional<EngineVersionInfo> DefaultEngineVersion(PublisherKind kind) {
    switch (kind) {
        case PublisherKind::kVllm:
            return EngineVersionInfo{
                "0.29.0", {0, 29, 0}, EngineVersionSource::kNotConfigured};
        case PublisherKind::kSglang:
            return EngineVersionInfo{
                "0.5.21", {0, 5, 21}, EngineVersionSource::kNotConfigured};
        case PublisherKind::kMooncake:
        case PublisherKind::kMemcache:
            return std::nullopt;
    }
    return std::nullopt;
}

EngineVersionSnapshot ProbeEngineVersions(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget) {
    const auto deadline = Clock::now() + budget;
    std::map<std::pair<PublisherKind, std::string>, size_t> job_indices;
    std::vector<ProbeJob> jobs;
    std::vector<std::pair<const common::ServiceConfig*, std::optional<size_t>>>
        bindings;
    for (const auto& entry : services) {
        const auto& service = entry.service;
        const auto kind = service.publisher_kind;
        if (common::IsSharedStorePublisher(kind)) continue;
        if (!entry.engine_http_base_url) {
            const auto fallback = DefaultEngineVersion(kind);
            LOG(WARNING) << "engine_http_base_url is not configured; using "
                            "compatibility version"
                         << " service_key="
                         << MakeServiceKey(service.instance_id,
                                           service.tenant_id, service.dp_rank)
                         << " version=" << fallback->effective_version;
            continue;
        }
        auto base_url = NormalizeBaseUrl(*entry.engine_http_base_url);
        if (!base_url) {
            bindings.emplace_back(&service, std::nullopt);
            continue;
        }
        const auto [it, inserted] =
            job_indices.try_emplace({kind, *base_url}, jobs.size());
        if (inserted) jobs.push_back({kind, std::move(*base_url), {}});
        bindings.emplace_back(&service, it->second);
    }
    RunProbes(jobs, deadline);

    EngineVersionSnapshot snapshot;
    for (const auto& [service, index] : bindings) {
        const EngineVersionKey key{
            MakeServiceKey(service->instance_id, service->tenant_id,
                           service->dp_rank),
            service->endpoint, service->publisher_kind};
        if (index && jobs[*index].result.version) {
            const auto& version = *jobs[*index].result.version;
            snapshot.try_emplace(key, version);
            LOG(INFO) << "Detected inference engine version service_key="
                      << key.service_key
                      << " version=" << version.effective_version;
        } else {
            auto fallback = *DefaultEngineVersion(service->publisher_kind);
            fallback.source = EngineVersionSource::kProbeFailed;
            LOG(WARNING) << "Engine version probe failed; keeping KV event "
                            "subscription with compatibility version"
                         << " service_key=" << key.service_key
                         << " version=" << fallback.effective_version
                         << " error="
                         << (index ? jobs[*index].result.error
                                   : "invalid engine_http_base_url");
            snapshot.try_emplace(key, std::move(fallback));
        }
    }
    return snapshot;
}

}  // namespace mooncake::conductor::kvevent
