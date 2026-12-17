#pragma once

#include <array>
#include <chrono>
#include <compare>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>

#include "conductor/common/types.h"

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

// Only probes explicitly configured engine endpoints. Missing entries use
// DefaultEngineVersion. This function does not hold any EventManager locks.
EngineVersionSnapshot ProbeEngineVersions(
    std::span<const StaticServiceConfig> services,
    std::chrono::milliseconds budget = std::chrono::seconds(3));

}  // namespace mooncake::conductor::kvevent
