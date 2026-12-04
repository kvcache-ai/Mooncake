#include "config/master_config_stage.h"

#include <string>
#include <thread>
#include <vector>

#include "environ.h"

namespace mooncake {

ConfigProvenance MasterConfigBuildResult::ProvenanceOf(
    const std::string& key) const {
    const auto it = origins.find(key);
    if (it == origins.end()) {
        return {};
    }
    return it->second;
}

tl::expected<CliParseResult, ConfigDiagnostic> ParseMasterCliFlags(
    int argc, char* argv[]) {
    MasterConfig defaults{};
    ConfigSchema schema;
    master_config_internal::DescribeMasterConfig(schema, defaults, 0);
    return schema.ParseArgv(argc, argv);
}

std::string FormatMasterConfigHelp(std::string_view version) {
    MasterConfig defaults{};
    ConfigSchema schema;
    master_config_internal::DescribeMasterConfig(schema, defaults, 0);

    std::string header = "mooncake_master ";
    header.append(version);
    header.append(
        "\nUsage: mooncake_master [options]\n"
        "\nBootstrap / logging flags:\n"
        "  --config_path <string>  Master service config file path "
        "(YAML/JSON)\n"
        "  --version               Print version and exit\n"
        "  --help, -h              Show this help message and exit\n"
        "  (Standard glog flags such as --log_dir, --v, --logtostderr are also "
        "supported.)\n");
    return schema.FormatHelp(header);
}

std::span<const ConfigOptionMeta> GetMasterConfigSchema() {
    static const std::vector<ConfigOptionMeta> kSchema = [] {
        MasterConfig defaults{};
        ConfigSchema schema;
        master_config_internal::DescribeMasterConfig(schema, defaults, 0);
        return schema.Metadata();
    }();
    return kSchema;
}

tl::expected<MasterConfigBuildResult, ConfigDiagnostic> BuildMasterConfig(
    const MasterConfigInput& input) {
    MasterConfigBuildResult result;
    const uint32_t hw_concurrency = input.hardware_concurrency.value_or(
        std::thread::hardware_concurrency());

    ConfigSchema schema;
    master_config_internal::DescribeMasterConfig(schema, result.config,
                                                 hw_concurrency);

    ConfigSourceContext ctx;
    ctx.file = input.file;
    ctx.cli = &input.cli;
    ctx.env = input.env != nullptr ? input.env : &Environ::Process();

    if (auto r = schema.Resolve(ctx, result.origins, result.warnings); !r) {
        return tl::make_unexpected(r.error());
    }
    if (auto r = schema.Validate(result.origins, result.warnings); !r) {
        return tl::make_unexpected(r.error());
    }
    if (auto r = master_config_internal::ValidateMasterCrossFieldRules(
            input, result.config, result.origins, result.warnings);
        !r) {
        return tl::make_unexpected(r.error());
    }
    return result;
}

std::string FormatMasterConfig(const MasterConfig& config,
                               const ConfigOriginMap& origins) {
    // Local snapshot binds read-only formatters through the same Describe
    // function without const_cast or duplicating field descriptions.
    MasterConfig snapshot = config;
    ConfigSchema schema;
    master_config_internal::DescribeMasterConfig(schema, snapshot, 0);

    const std::string header =
        "Master service started on port " + std::to_string(snapshot.rpc.port) +
        " (resolved configuration; non-default origins annotated):";
    return schema.Format(origins, header);
}

std::string FormatMasterConfig(const MasterConfigBuildResult& result) {
    return FormatMasterConfig(result.config, result.origins);
}

}  // namespace mooncake
