#include "conductor/kvevent/engine_version.h"

#include <curl/curl.h>
#include <glog/logging.h>
#include <json/json.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <regex>
#include <set>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "ascii_string.h"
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
constexpr size_t kMaxMetricsLineBytes = 64 * 1024;
constexpr size_t kMaxMetricsStreamBytes = 32 * 1024 * 1024;
constexpr auto kConnectTimeout = 500ms;
constexpr auto kRequestTimeout = 1000ms;

bool ParseJsonObject(std::string_view body, Json::Value* object) {
    Json::CharReaderBuilder builder;
    builder["allowComments"] = false;
    builder["collectComments"] = false;
    builder["failIfExtra"] = true;
    builder["rejectDupKeys"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    return !body.empty() &&
           reader->parse(body.data(), body.data() + body.size(), object,
                         nullptr) &&
           object->isObject();
}

bool JsonInt64(const Json::Value& value, int64_t* out) {
    if (value.type() == Json::intValue) {
        *out = value.asInt64();
        return true;
    }
    if (value.type() == Json::uintValue &&
        value.asUInt64() <=
            static_cast<Json::UInt64>(std::numeric_limits<int64_t>::max())) {
        *out = static_cast<int64_t>(value.asUInt64());
        return true;
    }
    return false;
}

std::optional<EngineVersionInfo> ParsePackageVersion(
    const Json::Value& object) {
    if (!object.isMember("version") || !object["version"].isString()) {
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

std::optional<EngineVersionInfo> ParseVersion(std::string_view body) {
    Json::Value object;
    if (!ParseJsonObject(body, &object)) {
        return std::nullopt;
    }
    return ParsePackageVersion(object);
}

std::optional<std::string> ReadNonEmptyString(const Json::Value& obj,
                                              const char* key) {
    if (obj.isMember(key) && obj[key].isString() &&
        !obj[key].asString().empty()) {
        return obj[key].asString();
    }
    return std::nullopt;
}

bool IsBenignHicacheDisabledReason(std::string_view reason) {
    return reason == "Hierarchical cache is disabled" ||
           reason == "HiCache controller is not attached" ||
           reason == "Mooncake storage is not attached";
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

struct MetricsStreamState {
    VllmMetricsInfo info;
    bool matched_any = false;
    std::string line_buf;
    bool skipping_long_line = false;
    size_t total_bytes = 0;
    bool stream_limit_exceeded = false;

    void ProcessLine(std::string_view line) {
        if (ParseVllmMetricsLine(line, &info)) {
            matched_any = true;
        }
    }

    void Finish() {
        if (!skipping_long_line && !line_buf.empty()) {
            ProcessLine(line_buf);
        }
        line_buf.clear();
    }
};

size_t AppendMetricsStream(char* data, size_t size, size_t count,
                           void* context) noexcept {
    auto& state = *static_cast<MetricsStreamState*>(context);
    if (size != 0 &&
        count > (kMaxMetricsStreamBytes - state.total_bytes) / size) {
        state.stream_limit_exceeded = true;
        return 0;
    }
    const size_t bytes = size * count;
    state.total_bytes += bytes;
    try {
        size_t offset = 0;
        while (offset < bytes) {
            const char* chunk = data + offset;
            const size_t remaining = bytes - offset;
            const void* nl = std::memchr(chunk, '\n', remaining);
            const size_t seg_len =
                nl != nullptr
                    ? static_cast<size_t>(static_cast<const char*>(nl) - chunk)
                    : remaining;
            if (state.skipping_long_line) {
                if (nl != nullptr) {
                    state.skipping_long_line = false;
                }
            } else if (state.line_buf.empty() && nl != nullptr) {
                if (seg_len <= kMaxMetricsLineBytes) {
                    state.ProcessLine(std::string_view(chunk, seg_len));
                }
            } else {
                if (state.line_buf.size() + seg_len > kMaxMetricsLineBytes) {
                    state.line_buf.clear();
                    if (nl == nullptr) {
                        state.skipping_long_line = true;
                    }
                } else {
                    state.line_buf.append(chunk, seg_len);
                    if (nl != nullptr) {
                        state.ProcessLine(state.line_buf);
                        state.line_buf.clear();
                    }
                }
            }
            offset += seg_len + (nl != nullptr ? 1 : 0);
        }
        return bytes;
    } catch (...) {
        return 0;
    }
}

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

bool ConfigureCurlBase(CURL* curl, const std::string& url,
                       std::chrono::milliseconds timeout) {
    if (timeout <= 0ms) return false;
    // Reset options while keeping the handle's connection pool/DNS cache so a
    // follow-up /metrics call reuses the TCP connection without inheriting
    // /version's 1 MiB response cap.
    curl_easy_reset(curl);
    const long connect_ms = std::max<long>(
        1, static_cast<long>(std::min(timeout, kConnectTimeout).count()));
    const long total_ms = std::max<long>(1, static_cast<long>(timeout.count()));
    return curl_easy_setopt(curl, CURLOPT_URL, url.c_str()) == CURLE_OK &&
           curl_easy_setopt(curl, CURLOPT_PROXY, "") == CURLE_OK &&
           curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L) == CURLE_OK &&
           curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L) == CURLE_OK &&
           curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, connect_ms) ==
               CURLE_OK &&
           curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, total_ms) == CURLE_OK;
}

std::string FetchBoundedBody(CURL* curl, const std::string& url,
                             std::chrono::milliseconds timeout,
                             std::string* body_out) {
    ResponseBody body;
    if (!ConfigureCurlBase(curl, url, timeout) ||
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, AppendResponse) !=
            CURLE_OK ||
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body) != CURLE_OK ||
        curl_easy_setopt(curl, CURLOPT_MAXFILESIZE_LARGE,
                         static_cast<curl_off_t>(kMaxResponseBytes)) !=
            CURLE_OK) {
        return "could not configure the HTTP client";
    }
    const CURLcode status = curl_easy_perform(curl);
    if (body.too_large || status == CURLE_FILESIZE_EXCEEDED) {
        return "HTTP response exceeds the size limit";
    }
    if (status != CURLE_OK) return curl_easy_strerror(status);
    long http_status = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_status);
    if (http_status != 200) {
        return "HTTP status " + std::to_string(http_status);
    }
    *body_out = std::move(body.text);
    return "";
}

std::string FetchVllmMetrics(CURL* curl, const std::string& url,
                             std::chrono::milliseconds timeout,
                             std::optional<VllmMetricsInfo>* metrics_out) {
    MetricsStreamState state;
    // Do not set CURLOPT_MAXFILESIZE_LARGE on /metrics: large vLLM instances
    // routinely emit multi-MiB Prometheus histograms. AppendMetricsStream
    // enforces a 64 KiB line cap and a 32 MiB streaming cap instead.
    if (!ConfigureCurlBase(curl, url, timeout) ||
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, AppendMetricsStream) !=
            CURLE_OK ||
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &state) != CURLE_OK) {
        return "could not configure the HTTP client";
    }
    const CURLcode status = curl_easy_perform(curl);
    if (state.stream_limit_exceeded) {
        return "HTTP metrics response exceeds the streaming size limit";
    }
    if (status != CURLE_OK) return curl_easy_strerror(status);
    long http_status = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_status);
    if (http_status != 200) {
        return "HTTP status " + std::to_string(http_status);
    }
    state.Finish();
    if (state.matched_any) {
        *metrics_out = std::move(state.info);
    }
    return "";
}

struct RawProbeResult {
    std::optional<EngineVersionInfo> version;
    std::optional<VllmMetricsInfo> vllm_metrics;
    std::string raw_server_info_body;
    std::string error;
};

RawProbeResult ProbeVllm(std::string_view base_url,
                         std::chrono::milliseconds timeout,
                         bool probe_metrics) {
    if (timeout <= 0ms) {
        return {.error = "probe timeout budget exhausted"};
    }
    const auto deadline = Clock::now() + timeout;
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(),
                                                             curl_easy_cleanup);
    if (!curl) return {.error = "could not create the HTTP client"};

    std::string version_body;
    if (auto err = FetchBoundedBody(
            curl.get(), std::string(base_url) + "/version", timeout,
            &version_body);
        !err.empty()) {
        return {.error = std::move(err)};
    }
    auto version = ParseVersion(version_body);
    if (!version) return {.error = "response has no valid version"};

    RawProbeResult result;
    result.version = std::move(version);
    if (probe_metrics) {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - Clock::now());
        if (remaining > 0ms) {
            std::optional<VllmMetricsInfo> metrics;
            const auto metrics_err = FetchVllmMetrics(
                curl.get(), std::string(base_url) + "/metrics", remaining,
                &metrics);
            if (!metrics_err.empty()) {
                VLOG(1) << "Optional vLLM /metrics probe failed base_url="
                        << base_url << " error=" << metrics_err;
            } else if (metrics) {
                result.vllm_metrics = std::move(metrics);
            }
        }
    }
    return result;
}

RawProbeResult ProbeSglangRaw(std::string_view base_url,
                              std::chrono::milliseconds timeout) {
    if (timeout <= 0ms) {
        return {.error = "probe timeout budget exhausted"};
    }
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(),
                                                             curl_easy_cleanup);
    if (!curl) return {.error = "could not create the HTTP client"};

    std::string body;
    if (auto err = FetchBoundedBody(
            curl.get(), std::string(base_url) + "/server_info", timeout, &body);
        !err.empty()) {
        return {.error = std::move(err)};
    }
    RawProbeResult result;
    result.raw_server_info_body = std::move(body);
    return result;
}

struct ProbeJob {
    PublisherKind kind;
    std::string base_url;
    RawProbeResult result;
};

void RunProbes(std::vector<ProbeJob>& jobs, Clock::time_point deadline,
               bool probe_vllm_metrics) {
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
            const auto req_timeout = std::min(remaining, kRequestTimeout);
            try {
                job.result =
                    job.kind == PublisherKind::kSglang
                        ? ProbeSglangRaw(job.base_url, req_timeout)
                        : ProbeVllm(job.base_url, req_timeout,
                                    probe_vllm_metrics);
            } catch (const std::exception&) {
                // A parser exception must not escape the probe thread and
                // prevent the other services from subscribing.
                job.result.error =
                    "could not process the engine metadata response";
            }
        }
    };
    std::vector<std::jthread> workers;
    for (size_t i = 1; i < std::min(jobs.size(), kMaxParallelProbes); ++i) {
        try {
            workers.emplace_back(worker);
        } catch (const std::system_error&) {
            LOG(WARNING)
                << "Could not start another engine metadata probe worker; "
                   "continuing with the available workers";
            break;
        }
    }
    worker();
}

EngineProbeSnapshot ProbeEnginesImpl(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget, bool probe_vllm_metrics) {
    const auto deadline = Clock::now() + budget;
    std::map<std::pair<PublisherKind, std::string>, size_t> job_indices;
    std::vector<ProbeJob> jobs;
    struct ServiceBinding {
        const common::ServiceConfig* service;
        std::optional<size_t> job_index;
        std::optional<std::string> normalized_base_url;
    };
    std::vector<ServiceBinding> bindings;
    for (const auto& entry : services) {
        const auto& service = entry.service;
        const auto kind = service.publisher_kind;
        if (kind == PublisherKind::kMooncake) continue;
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
        auto base_url = NormalizeEngineHttpBaseUrl(*entry.engine_http_base_url);
        if (!base_url) {
            bindings.push_back({&service, std::nullopt, std::nullopt});
            continue;
        }
        const auto [it, inserted] =
            job_indices.try_emplace({kind, *base_url}, jobs.size());
        if (inserted) jobs.push_back({kind, *base_url, {}});
        bindings.push_back({&service, it->second, std::move(*base_url)});
    }
    RunProbes(jobs, deadline, probe_vllm_metrics);

    EngineProbeSnapshot snapshot;
    for (const auto& binding : bindings) {
        const auto* service = binding.service;
        const EngineVersionKey key{
            MakeServiceKey(service->instance_id, service->tenant_id,
                           service->dp_rank),
            service->endpoint, service->publisher_kind};
        auto record_failure = [&](const std::string& error) {
            auto fallback = *DefaultEngineVersion(service->publisher_kind);
            fallback.source = EngineVersionSource::kProbeFailed;
            LOG(WARNING) << "Engine version probe failed; keeping KV event "
                            "subscription with compatibility version"
                         << " service_key=" << key.service_key
                         << " version=" << fallback.effective_version
                         << " error=" << error;
            snapshot.try_emplace(
                key, EngineProbeInfo{.version = std::move(fallback),
                                     .normalized_base_url =
                                         binding.normalized_base_url});
        };

        if (!binding.job_index) {
            record_failure("invalid engine_http_base_url");
            continue;
        }
        const auto& job = jobs[*binding.job_index];
        if (service->publisher_kind == PublisherKind::kSglang) {
            if (!job.result.error.empty()) {
                record_failure(job.result.error);
                continue;
            }
            EngineVersionInfo version{};
            SglangServerMetadata metadata{};
            std::string parse_error;
            try {
                parse_error = ParseSglangServerInfo(
                    job.result.raw_server_info_body, *service, &version,
                    &metadata);
            } catch (const std::exception&) {
                parse_error = "could not process SGLang /server_info response";
            }
            if (!parse_error.empty()) {
                record_failure(parse_error);
                continue;
            }
            LOG(INFO) << "Detected inference engine version service_key="
                      << key.service_key
                      << " version=" << version.effective_version;
            snapshot.try_emplace(
                key,
                EngineProbeInfo{.version = std::move(version),
                                .sglang_metadata = std::move(metadata),
                                .normalized_base_url =
                                    binding.normalized_base_url});
        } else {
            if (!job.result.version) {
                record_failure(job.result.error);
                continue;
            }
            const auto& version = *job.result.version;
            LOG(INFO) << "Detected inference engine version service_key="
                      << key.service_key
                      << " version=" << version.effective_version;
            snapshot.try_emplace(
                key,
                EngineProbeInfo{.version = version,
                                .vllm_metrics = job.result.vllm_metrics,
                                .normalized_base_url =
                                    binding.normalized_base_url});
        }
    }
    return snapshot;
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
            return std::nullopt;
    }
    return std::nullopt;
}

// Probe only the explicitly configured origin (no credentials, path, proxy,
// redirect or protocol inferred from a KV publisher).
std::optional<std::string> NormalizeEngineHttpBaseUrl(std::string_view url) {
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

bool ParseVllmMetricsLine(std::string_view line, VllmMetricsInfo* out) {
    if (out == nullptr) return false;
    while (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
        line.remove_suffix(1);
    }

    constexpr std::string_view kColonPrefix = "vllm:cache_config_info{";
    constexpr std::string_view kUnderscorePrefix = "vllm_cache_config_info{";
    size_t pos = 0;
    if (line.starts_with(kColonPrefix)) {
        pos = kColonPrefix.size();
    } else if (line.starts_with(kUnderscorePrefix)) {
        pos = kUnderscorePrefix.size();
    } else {
        return false;
    }

    const auto skip_ws = [&] {
        while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) {
            ++pos;
        }
    };

    std::optional<std::string> mamba_cache_mode;
    std::optional<bool> enable_prefix_caching;
    std::optional<int64_t> block_size;
    std::optional<std::string> prefix_caching_hash_algo;
    bool closed = false;

    while (pos < line.size()) {
        skip_ws();
        if (pos >= line.size()) return false;
        if (line[pos] == '}') {
            ++pos;
            closed = true;
            break;
        }
        const size_t name_start = pos;
        while (pos < line.size() &&
               ((line[pos] >= 'a' && line[pos] <= 'z') ||
                (line[pos] >= 'A' && line[pos] <= 'Z') ||
                (line[pos] >= '0' && line[pos] <= '9') || line[pos] == '_')) {
            ++pos;
        }
        if (pos == name_start) return false;
        const std::string_view label_name =
            line.substr(name_start, pos - name_start);

        skip_ws();
        if (pos >= line.size() || line[pos] != '=') return false;
        ++pos;
        skip_ws();
        if (pos >= line.size() || line[pos] != '"') return false;
        ++pos;

        std::string label_value;
        bool quote_closed = false;
        while (pos < line.size()) {
            const char ch = line[pos++];
            if (ch == '"') {
                quote_closed = true;
                break;
            }
            if (ch == '\\') {
                if (pos >= line.size()) return false;
                const char escaped = line[pos++];
                if (escaped == 'n') {
                    label_value.push_back('\n');
                } else if (escaped == '\\' || escaped == '"') {
                    label_value.push_back(escaped);
                } else {
                    label_value.push_back('\\');
                    label_value.push_back(escaped);
                }
                continue;
            }
            label_value.push_back(ch);
        }
        if (!quote_closed) return false;

        if (label_name == "mamba_cache_mode") {
            if (!label_value.empty()) {
                mamba_cache_mode = std::move(label_value);
            }
        } else if (label_name == "enable_prefix_caching") {
            if (AsciiCaseInsensitiveEquals(label_value, "true")) {
                enable_prefix_caching = true;
            } else if (AsciiCaseInsensitiveEquals(label_value, "false")) {
                enable_prefix_caching = false;
            }
        } else if (label_name == "block_size") {
            if (auto parsed = TryParseInteger<int64_t>(label_value);
                parsed && *parsed > 0) {
                block_size = *parsed;
            }
        } else if (label_name == "prefix_caching_hash_algo") {
            if (!label_value.empty()) {
                prefix_caching_hash_algo = std::move(label_value);
            }
        }

        skip_ws();
        if (pos < line.size() && line[pos] == ',') {
            ++pos;
            continue;
        }
        if (pos < line.size() && line[pos] == '}') {
            ++pos;
            closed = true;
            break;
        }
        return false;
    }

    if (!closed) return false;
    if (pos < line.size() && line[pos] != ' ' && line[pos] != '\t') {
        return false;
    }

    if (mamba_cache_mode) {
        if (*mamba_cache_mode != "align") {
            out->any_non_align_mamba = true;
            out->mamba_cache_mode = std::move(*mamba_cache_mode);
        } else if (!out->any_non_align_mamba) {
            out->mamba_cache_mode = std::move(*mamba_cache_mode);
        }
    }
    if (enable_prefix_caching) {
        out->enable_prefix_caching = *enable_prefix_caching;
    }
    if (block_size) {
        out->block_size = *block_size;
    }
    if (prefix_caching_hash_algo) {
        out->prefix_caching_hash_algo = std::move(*prefix_caching_hash_algo);
    }
    return true;
}

std::string ParseSglangServerInfo(std::string_view body,
                                  const common::ServiceConfig& service,
                                  EngineVersionInfo* version,
                                  SglangServerMetadata* metadata) {
    if (version == nullptr || metadata == nullptr) {
        return "output parameter is null";
    }
    *version = {};
    *metadata = {};

    Json::Value object;
    if (!ParseJsonObject(body, &object)) {
        return "invalid SGLang /server_info JSON";
    }
    auto parsed_version = ParsePackageVersion(object);
    if (!parsed_version) {
        return "response has no valid version";
    }
    *version = std::move(*parsed_version);

    if (object.isMember("disable_radix_cache") &&
        object["disable_radix_cache"].isBool() &&
        object["disable_radix_cache"].asBool()) {
        metadata->disable_radix_cache = true;
        metadata->fail_closed_reason = "SGLang radix cache is disabled";
    }

    if (object.isMember("page_size") && !object["page_size"].isNull()) {
        int64_t parsed_page_size = 0;
        if (!JsonInt64(object["page_size"], &parsed_page_size) ||
            parsed_page_size <= 0) {
            if (!metadata->fail_closed_reason) {
                metadata->fail_closed_reason =
                    "invalid SGLang page_size in /server_info";
            }
        } else {
            metadata->page_size = parsed_page_size;
            if (service.block_size > 0 &&
                parsed_page_size != service.block_size &&
                !metadata->fail_closed_reason) {
                metadata->fail_closed_reason =
                    "SGLang page_size does not match registered block_size";
            }
        }
    }

    if (auto domain = ReadNonEmptyString(object, "supernode_domain")) {
        metadata->supernode_domain = std::move(*domain);
    }

    if (object.isMember("is_hybrid_ssm") && object["is_hybrid_ssm"].isBool() &&
        object["is_hybrid_ssm"].asBool()) {
        metadata->is_hybrid_ssm = true;
    }

    if (object.isMember("internal_states") &&
        object["internal_states"].isArray()) {
        for (const auto& state : object["internal_states"]) {
            if (!state.isObject()) continue;
            if (state.isMember("is_hybrid_ssm") &&
                state["is_hybrid_ssm"].isBool() &&
                state["is_hybrid_ssm"].asBool()) {
                metadata->is_hybrid_ssm = true;
            }
            if (!state.isMember("memory_usage") ||
                !state["memory_usage"].isObject()) {
                continue;
            }
            const auto& mem = state["memory_usage"];
            if (mem.isMember("token_capacity_swa") &&
                !mem["token_capacity_swa"].isNull()) {
                metadata->is_hybrid_swa = true;
            }
            if (mem.isMember("token_capacity_window") &&
                ((mem["token_capacity_window"].isObject() ||
                  mem["token_capacity_window"].isArray()) &&
                 !mem["token_capacity_window"].empty())) {
                metadata->is_hybrid_swa = true;
            }
            if (mem.isMember("token_capacity_mamba") &&
                !mem["token_capacity_mamba"].isNull()) {
                int64_t mamba_cap = 0;
                if (JsonInt64(mem["token_capacity_mamba"], &mamba_cap) &&
                    mamba_cap > 0) {
                    metadata->is_hybrid_ssm = true;
                }
            }
        }
    }

    // S0: disable_radix_cache or page_size conflict fail-closes immediately.
    if (metadata->fail_closed_reason) {
        return "";
    }

    const auto fail_closed_if_hybrid_without_l3 = [&] {
        if (metadata->is_hybrid_swa) {
            metadata->fail_closed_reason =
                "SGLang hybrid SWA model has no verified L3 layout in "
                "/server_info";
        } else if (metadata->is_hybrid_ssm) {
            metadata->fail_closed_reason =
                "SGLang hybrid SSM model has no verified L3 layout in "
                "/server_info";
        }
    };

    if (!object.isMember("hicache_object_layout") ||
        object["hicache_object_layout"].isNull()) {
        fail_closed_if_hybrid_without_l3();
        return "";
    }

    const auto& hicache = object["hicache_object_layout"];
    if (!hicache.isObject()) {
        metadata->fail_closed_reason =
            "malformed hicache_object_layout in /server_info";
        return "";
    }
    if (!hicache.isMember("enabled") || !hicache["enabled"].isBool()) {
        metadata->fail_closed_reason =
            "hicache_object_layout missing boolean enabled field";
        return "";
    }

    if (!hicache["enabled"].asBool()) {
        // S3 / S5: hybrid SWA or SSM without an enabled L3 layout.
        fail_closed_if_hybrid_without_l3();
        if (metadata->fail_closed_reason) {
            return "";
        }
        // S4: enabled == false for any reason outside the benign disabled list.
        std::string reason;
        if (hicache.isMember("reason") && hicache["reason"].isString()) {
            reason = hicache["reason"].asString();
        }
        if (!IsBenignHicacheDisabledReason(reason)) {
            metadata->fail_closed_reason =
                reason.empty()
                    ? "SGLang hicache_object_layout is disabled without a "
                      "known benign reason"
                    : "SGLang hicache_object_layout disabled: " + reason;
        }
        return "";
    }

    if (!hicache.isMember("backend") || !hicache["backend"].isString()) {
        metadata->fail_closed_reason =
            "hicache_object_layout missing backend field";
        return "";
    }
    if (AsciiToLower(hicache["backend"].asString()) != "mooncake") {
        fail_closed_if_hybrid_without_l3();
        return "";
    }

    const auto validate_page_size_field = [&](const Json::Value& container) {
        if (!container.isMember("page_size") || container["page_size"].isNull())
            return true;
        int64_t parsed = 0;
        if (!JsonInt64(container["page_size"], &parsed) || parsed <= 0) {
            metadata->fail_closed_reason =
                "invalid page_size in hicache_object_layout";
            return false;
        }
        if (metadata->page_size && *metadata->page_size != parsed) {
            metadata->fail_closed_reason =
                "hicache_object_layout page_size conflicts with server "
                "page_size";
            return false;
        }
        if (service.block_size > 0 && parsed != service.block_size) {
            metadata->fail_closed_reason =
                "hicache_object_layout page_size does not match registered "
                "block_size";
            return false;
        }
        metadata->page_size = parsed;
        return true;
    };

    if (!validate_page_size_field(hicache)) {
        return "";
    }

    const Json::Value* layout_body = nullptr;
    if (hicache.isMember("hicache_object_layout") &&
        hicache["hicache_object_layout"].isObject()) {
        layout_body = &hicache["hicache_object_layout"];
    } else if (hicache.isMember("pools")) {
        layout_body = &hicache;
    } else {
        metadata->fail_closed_reason =
            "hicache_object_layout enabled without layout payload";
        return "";
    }

    if (!validate_page_size_field(*layout_body)) {
        return "";
    }

    if (!layout_body->isMember("pools") || !(*layout_body)["pools"].isArray() ||
        (*layout_body)["pools"].empty()) {
        metadata->fail_closed_reason = "hicache_object_layout has no pools";
        return "";
    }

    std::string normalized_prefix;
    const auto read_prefix = [&](const Json::Value& container) -> bool {
        if (!container.isMember("key_prefix") ||
            container["key_prefix"].isNull()) {
            return true;
        }
        if (!container["key_prefix"].isString()) {
            metadata->fail_closed_reason =
                "hicache_object_layout key_prefix must be a string";
            return false;
        }
        normalized_prefix = container["key_prefix"].asString();
        // Match ParseSglangObjectKey's separator stripping so rule.key_prefix
        // compares equal to ParsedSglangObjectKey::namespace_prefix.
        if (!normalized_prefix.empty() && normalized_prefix.back() == '_') {
            normalized_prefix.pop_back();
        }
        return true;
    };
    if (layout_body->isMember("key_prefix")) {
        if (!read_prefix(*layout_body)) return "";
    } else if (hicache.isMember("key_prefix")) {
        if (!read_prefix(hicache)) return "";
    }

    std::optional<std::string> extra_key =
        ReadNonEmptyString(*layout_body, "extra_key");
    if (!extra_key) extra_key = ReadNonEmptyString(hicache, "extra_key");
    if (!extra_key) extra_key = ReadNonEmptyString(object, "extra_key");
    if (!extra_key) extra_key = ReadNonEmptyString(*layout_body, "lora_name");
    if (!extra_key) extra_key = ReadNonEmptyString(hicache, "lora_name");
    if (!extra_key && !service.lora_name.empty()) {
        extra_key = service.lora_name;
    }

    struct MergedPool {
        std::string id;
        std::string raw_pool;
        std::string hit_policy;
        prefixindex::MatchPolicy match = prefixindex::MatchPolicy::kDense;
        int64_t trailing_pages = 0;
        int64_t trailing_blocks = 0;
        bool required = true;
        std::vector<std::string> suffixes;
        std::set<std::string> suffix_set;
    };

    std::vector<MergedPool> merged_pools;
    std::map<std::tuple<std::string, std::string, int64_t>, size_t> merge_key;
    std::set<std::string> used_group_ids;
    std::map<std::string, size_t> suffix_owner;

    const auto& pools = (*layout_body)["pools"];
    for (Json::ArrayIndex idx = 0; idx < pools.size(); ++idx) {
        const auto& entry = pools[idx];
        if (!entry.isObject()) {
            metadata->fail_closed_reason =
                "hicache_object_layout pool entry must be an object";
            return "";
        }
        auto pool_name = ReadNonEmptyString(entry, "pool");
        if (!pool_name) {
            metadata->fail_closed_reason =
                "hicache_object_layout pool missing non-empty pool name";
            return "";
        }
        auto hit_policy = ReadNonEmptyString(entry, "hit_policy");
        if (!hit_policy) {
            metadata->fail_closed_reason =
                "hicache_object_layout pool missing hit_policy";
            return "";
        }

        prefixindex::MatchPolicy match = prefixindex::MatchPolicy::kDense;
        int64_t trailing_pages = 0;
        int64_t trailing_blocks = 0;
        bool required = true;
        if (*hit_policy == "all_pages") {
            match = prefixindex::MatchPolicy::kDense;
        } else if (*hit_policy == "trailing_pages") {
            if (!entry.isMember("trailing_pages") ||
                !JsonInt64(entry["trailing_pages"], &trailing_pages) ||
                trailing_pages <= 0) {
                metadata->fail_closed_reason =
                    "hicache_object_layout trailing_pages policy requires a "
                    "positive integer trailing_pages";
                return "";
            }
            if (trailing_pages == 1) {
                match = prefixindex::MatchPolicy::kCheckpoint;
                trailing_blocks = 0;
            } else {
                match = prefixindex::MatchPolicy::kWindow;
                trailing_blocks = trailing_pages;
            }
        } else if (*hit_policy == "block_groups") {
            match = prefixindex::MatchPolicy::kDense;
            required = false;
        } else {
            metadata->fail_closed_reason =
                "unsupported SGLang hicache_object_layout hit_policy: " +
                *hit_policy;
            return "";
        }

        if (!entry.isMember("suffixes") || !entry["suffixes"].isArray() ||
            entry["suffixes"].empty()) {
            metadata->fail_closed_reason =
                "hicache_object_layout pool missing suffixes array";
            return "";
        }
        std::vector<std::string> entry_suffixes;
        entry_suffixes.reserve(entry["suffixes"].size());
        for (const auto& suffix_val : entry["suffixes"]) {
            if (!suffix_val.isString()) {
                metadata->fail_closed_reason =
                    "hicache_object_layout pool suffix must be a string";
                return "";
            }
            entry_suffixes.push_back(suffix_val.asString());
        }

        const auto key =
            std::make_tuple(*pool_name, *hit_policy, trailing_pages);
        size_t group_slot = 0;
        if (const auto it = merge_key.find(key); it != merge_key.end()) {
            group_slot = it->second;
        } else {
            group_slot = merged_pools.size();
            std::string group_id = *pool_name;
            if (used_group_ids.contains(group_id)) {
                group_id = *pool_name + "#" + std::to_string(idx);
                while (used_group_ids.contains(group_id)) {
                    group_id.push_back('#');
                }
            }
            used_group_ids.insert(group_id);
            merge_key.emplace(key, group_slot);
            merged_pools.push_back(MergedPool{.id = std::move(group_id),
                                              .raw_pool = *pool_name,
                                              .hit_policy = *hit_policy,
                                              .match = match,
                                              .trailing_pages = trailing_pages,
                                              .trailing_blocks =
                                                  trailing_blocks,
                                              .required = required});
        }

        auto& merged = merged_pools[group_slot];
        for (const auto& suffix : entry_suffixes) {
            if (const auto existing = suffix_owner.find(suffix);
                existing != suffix_owner.end() &&
                existing->second != group_slot) {
                metadata->fail_closed_reason =
                    "duplicate suffix across SGLang hicache_object_layout "
                    "pools: " +
                    suffix;
                return "";
            }
            suffix_owner.try_emplace(suffix, group_slot);
            if (merged.suffix_set.insert(suffix).second) {
                merged.suffixes.push_back(suffix);
            }
        }
    }

    const bool any_required =
        std::any_of(merged_pools.begin(), merged_pools.end(),
                    [](const MergedPool& pool) { return pool.required; });
    if (!any_required) {
        metadata->fail_closed_reason =
            "SGLang hicache_object_layout has no required pools";
        return "";
    }

    // S2: Ordinary single "kv" all_pages pool with no hybrid SWA/SSM signal
    // stays on the ordinary fast path (l3_layout = nullopt).
    if (merged_pools.size() == 1 && merged_pools[0].raw_pool == "kv" &&
        merged_pools[0].hit_policy == "all_pages") {
        if (metadata->is_hybrid_swa || metadata->is_hybrid_ssm) {
            metadata->fail_closed_reason =
                "SGLang hybrid model only reports a single kv pool in "
                "hicache_object_layout";
        }
        return "";
    }

    // S1: Build the exact locked L3-only SourceLayout.
    const int64_t effective_page_size =
        metadata->page_size.value_or(service.block_size);
    if (effective_page_size <= 0 ||
        effective_page_size > prefixindex::kMaxBlockTokens) {
        metadata->fail_closed_reason =
            "invalid page_size for SGLang L3 cache layout";
        return "";
    }

    auto layout = std::make_shared<prefixindex::CacheLayout>();
    layout->id = service.model_name.empty()
                     ? "sglang-server-info"
                     : "sglang-server-info:" + service.model_name;
    layout->hash_unit_tokens = effective_page_size;
    layout->alignment_tokens = effective_page_size;
    layout->require_dense_group = false;
    layout->hash_domains = {prefixindex::HashDomain::kSglangStorage};
    layout->sglang_extra_key = std::move(extra_key);

    std::vector<prefixindex::ObjectPartRule> object_rules;
    layout->groups.reserve(merged_pools.size());
    for (size_t slot = 0; slot < merged_pools.size(); ++slot) {
        const auto& pool = merged_pools[slot];
        prefixindex::CacheGroupLayout group;
        group.id = pool.id;
        group.match = pool.match;
        group.block_tokens = effective_page_size;
        group.window_tokens = 0;
        group.trailing_blocks = pool.trailing_blocks;
        group.alignment_tokens = effective_page_size;
        group.required = pool.required;
        group.policy_confirmed = true;
        group.event_kind = pool.hit_policy;
        group.parts.clear();
        group.parts.reserve(pool.suffixes.size());

        std::set<std::string> used_part_names;
        for (size_t part_idx = 0; part_idx < pool.suffixes.size(); ++part_idx) {
            const auto& suffix = pool.suffixes[part_idx];
            // ValidateCacheLayout rejects empty part identifiers, while
            // ObjectPartRule::key_suffix preserves the exact suffix (including
            // "") for ParseSglangObjectKey exact matching.
            std::string part_name = suffix.empty() ? "default" : suffix;
            if (!used_part_names.insert(part_name).second) {
                part_name = "part#" + std::to_string(part_idx);
                while (!used_part_names.insert(part_name).second) {
                    part_name.push_back('#');
                }
            }
            group.parts.push_back(std::move(part_name));
            object_rules.push_back(
                prefixindex::ObjectPartRule{.key_prefix = normalized_prefix,
                                            .key_suffix = suffix,
                                            .group = slot,
                                            .part = part_idx,
                                            .replica = "default"});
        }
        layout->groups.push_back(std::move(group));
    }

    if (const std::string validation_error =
            prefixindex::ValidateCacheLayout(*layout);
        !validation_error.empty()) {
        metadata->fail_closed_reason =
            "invalid SGLang L3 layout from /server_info: " + validation_error;
        return "";
    }

    prefixindex::SourceLayout source_layout;
    source_layout.layout = std::move(layout);
    source_layout.source = prefixindex::LayoutSource::kSglang;
    source_layout.dynamic_groups_allowed = false;
    source_layout.objects = std::move(object_rules);
    source_layout.storage_domain =
        metadata->supernode_domain.value_or("context-default");
    source_layout.readable_domains = {source_layout.storage_domain};
    source_layout.hash_domain = prefixindex::HashDomain::kSglangStorage;
    metadata->l3_layout = std::move(source_layout);
    return "";
}

EngineVersionSnapshot ProbeEngineVersions(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget) {
    const auto probe_snapshot =
        ProbeEnginesImpl(services, budget, /*probe_vllm_metrics=*/false);
    EngineVersionSnapshot snapshot;
    for (const auto& [key, info] : probe_snapshot) {
        snapshot.try_emplace(key, info.version);
    }
    return snapshot;
}

EngineProbeSnapshot ProbeEngines(std::span<const StaticServiceConfig> services,
                                 std::chrono::milliseconds budget) {
    return ProbeEnginesImpl(services, budget, /*probe_vllm_metrics=*/true);
}

EngineProbeInfo ProbeSingleEngine(const common::ServiceConfig& service,
                                  std::string_view raw_base_url,
                                  std::chrono::milliseconds timeout) {
    if (service.publisher_kind == PublisherKind::kMooncake) {
        return EngineProbeInfo{
            .version = {"", {0, 0, 0}, EngineVersionSource::kNotConfigured}};
    }

    auto make_failed = [&](std::optional<std::string> normalized) {
        auto fallback = *DefaultEngineVersion(service.publisher_kind);
        fallback.source = EngineVersionSource::kProbeFailed;
        return EngineProbeInfo{.version = std::move(fallback),
                               .normalized_base_url = std::move(normalized)};
    };

    auto base_url = NormalizeEngineHttpBaseUrl(raw_base_url);
    if (!base_url) {
        return make_failed(std::nullopt);
    }
    if (const char* curl_error = CurlStartupError()) {
        LOG(WARNING) << "Engine metadata probe unavailable error="
                     << curl_error;
        return make_failed(std::move(base_url));
    }

    try {
        if (service.publisher_kind == PublisherKind::kSglang) {
            auto raw = ProbeSglangRaw(*base_url, timeout);
            if (!raw.error.empty()) {
                return make_failed(std::move(base_url));
            }
            EngineVersionInfo version{};
            SglangServerMetadata metadata{};
            if (!ParseSglangServerInfo(raw.raw_server_info_body, service,
                                       &version, &metadata)
                     .empty()) {
                return make_failed(std::move(base_url));
            }
            return EngineProbeInfo{.version = std::move(version),
                                   .sglang_metadata = std::move(metadata),
                                   .normalized_base_url = std::move(base_url)};
        }

        auto raw = ProbeVllm(*base_url, timeout, /*probe_metrics=*/true);
        if (!raw.version) {
            return make_failed(std::move(base_url));
        }
        return EngineProbeInfo{.version = std::move(*raw.version),
                               .vllm_metrics = std::move(raw.vllm_metrics),
                               .normalized_base_url = std::move(base_url)};
    } catch (const std::exception&) {
        return make_failed(std::move(base_url));
    }
}

}  // namespace mooncake::conductor::kvevent
