#pragma once

#include <array>
#include <chrono>
#include <compare>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "conductor/common/types.h"
#include "conductor/prefixindex/cache_layout.h"

namespace mooncake::conductor::kvevent {

struct StaticServiceConfig;

enum class EngineVersionSource { kNotConfigured, kDetected, kProbeFailed };

struct EngineVersionInfo {
    std::string effective_version;
    // Numeric major/minor/patch only; effective_version retains the suffix.
    // Use the source to distinguish an observed version from a fallback.
    std::array<uint32_t, 3> release;
    EngineVersionSource source;
};

std::optional<EngineVersionInfo> DefaultEngineVersion(
    common::PublisherKind kind);

// Keep the probe tied to the specific publisher even when registrations
// conflict on a service key.
struct EngineVersionKey {
    std::string service_key;
    std::string zmq_endpoint;
    common::PublisherKind publisher_kind;

    auto operator<=>(const EngineVersionKey&) const = default;
};

using EngineVersionSnapshot = std::map<EngineVersionKey, EngineVersionInfo>;

struct VllmMetricsInfo {
    std::optional<std::string> mamba_cache_mode;
    std::optional<bool> enable_prefix_caching;
    std::optional<int64_t> block_size;
    std::optional<std::string> prefix_caching_hash_algo;
    bool any_non_align_mamba = false;
};

struct SglangServerMetadata {
    std::optional<int64_t> page_size;
    bool disable_radix_cache = false;
    bool is_hybrid_swa = false;
    bool is_hybrid_ssm = false;
    std::optional<std::string> supernode_domain;
    std::optional<prefixindex::SourceLayout> l3_layout;
    std::optional<std::string> fail_closed_reason;
};

struct EngineProbeInfo {
    EngineVersionInfo version;
    std::optional<VllmMetricsInfo> vllm_metrics;
    std::optional<SglangServerMetadata> sglang_metadata;
    std::optional<std::string> normalized_base_url;
};

using EngineProbeSnapshot = std::map<EngineVersionKey, EngineProbeInfo>;

std::optional<std::string> NormalizeEngineHttpBaseUrl(std::string_view url);

// Parses a single Prometheus/OpenMetrics text line. Returns true when the line
// matches vllm:cache_config_info{...} or vllm_cache_config_info{...} and
// updates *out. May be called across multiple engine="..." series; sets
// any_non_align_mamba when any series reports a non-empty mode != "align".
bool ParseVllmMetricsLine(std::string_view line, VllmMetricsInfo* out);

// Parses a SGLang GET /server_info JSON response. Returns an empty string on
// valid JSON with a valid package version (filling *version and *metadata), or
// a non-empty error string if parsing fails.
std::string ParseSglangServerInfo(std::string_view body,
                                  const common::ServiceConfig& service,
                                  EngineVersionInfo* version,
                                  SglangServerMetadata* metadata);

// Only probes explicitly configured engine endpoints. Missing entries use
// DefaultEngineVersion. This function does not hold any EventManager locks.
EngineVersionSnapshot ProbeEngineVersions(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget = std::chrono::seconds(3));

// Probes explicitly configured engine endpoints for both version and native
// runtime metadata (vLLM /version + /metrics, SGLang /server_info). Missing
// entries are omitted from the snapshot. Does not hold any EventManager locks.
EngineProbeSnapshot ProbeEngines(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget = std::chrono::seconds(3));

// Probes a single engine endpoint without holding any EventManager locks.
EngineProbeInfo ProbeSingleEngine(
    const common::ServiceConfig& service, std::string_view raw_base_url,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(1000));

}  // namespace mooncake::conductor::kvevent
