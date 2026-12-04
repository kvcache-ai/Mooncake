#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "config_schema.h"
#include "master_config.h"

namespace mooncake {

class DefaultConfig;
class Environ;

using InterfaceAddressResolver =
    std::function<tl::expected<std::string, std::string>(const std::string&)>;

struct MasterConfigInput {
    const DefaultConfig* file = nullptr;
    CliFlagMap cli;
    // Defaults to Environ::Process() when null.
    const Environ* env = nullptr;
    // Defaults to std::thread::hardware_concurrency() when unset.
    std::optional<uint32_t> hardware_concurrency;
    // Defaults to GetInterfaceIPv4Address when empty.
    InterfaceAddressResolver interface_resolver;
};

struct MasterConfigBuildResult {
    MasterConfig config{};
    ConfigOriginMap origins;
    std::vector<ConfigDiagnostic> warnings;

    ConfigProvenance ProvenanceOf(const std::string& key) const;
};

// Parse Master CLI flags declared across MasterConfig domains directly from
// argv (supporting --key=val, --key val, -key=val, --kebab-case, and
// --[no]bool). Remaining bootstrap/glog flags stay in remaining_argv.
tl::expected<CliParseResult, ConfigDiagnostic> ParseMasterCliFlags(
    int argc, char* argv[]);

// Render --help output directly from MasterConfig domain schemas and defaults.
std::string FormatMasterConfigHelp(std::string_view version);

// Static metadata view projected directly from MasterConfig domain schemas.
std::span<const ConfigOptionMeta> GetMasterConfigSchema();

// Fixed startup configuration stage:
//   1. Resolve each domain's declared sources (default -> file -> CLI -> env)
//   2. Validate & normalize each domain's declared constraints & clamps
//   3. Enforce cross-field / cross-domain invariants (fail-fast)
tl::expected<MasterConfigBuildResult, ConfigDiagnostic> BuildMasterConfig(
    const MasterConfigInput& input);

// Render MasterConfig for startup logging using each option's declared
// formatter/redactor and optional provenance annotations.
std::string FormatMasterConfig(const MasterConfig& config,
                               const ConfigOriginMap& origins = {});
std::string FormatMasterConfig(const MasterConfigBuildResult& result);

namespace master_config_internal {

void DescribeMasterConfig(ConfigSchema& schema, MasterConfig& cfg,
                          uint32_t hardware_concurrency);
tl::expected<void, ConfigDiagnostic> ValidateMasterCrossFieldRules(
    const MasterConfigInput& input, MasterConfig& cfg, ConfigOriginMap& origins,
    std::vector<ConfigDiagnostic>& warnings);

}  // namespace master_config_internal

}  // namespace mooncake
