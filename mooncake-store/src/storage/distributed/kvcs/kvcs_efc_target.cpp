#include "storage/distributed/kvcs/kvcs_efc_target.h"

#include <glog/logging.h>
#include <yaml-cpp/yaml.h>

#include "environ.h"
#include "environment_value_parser.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

tl::expected<KvcsEfcTarget, ErrorCode> FromEnvironment() {
    const auto value = Environ::Process().Get(
        KvcsEnvironmentVariables::MOONCAKE_KVCS_MOUNTPOINT_INDEX.name);
    if (!value || value->empty()) return KvcsEfcTarget{};
    const auto index = TryParseEnvironmentValue<uint32_t>(*value);
    if (!index) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    return KvcsEfcTarget{.mountpoint_index = *index, .mountpoint_id = {}};
}

tl::expected<KvcsEfcTarget, ErrorCode> FromYaml(const std::string& path) {
    const auto root = YAML::LoadFile(path);
    const auto mounts = root["mountpoints"];
    if (!mounts || !mounts.IsSequence() || mounts.size() != 1)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    const auto mount = mounts[0];
    const uint32_t index = mount["mountpoint_index"].as<uint32_t>();
    if (index == 0) return KvcsEfcTarget{};
    const std::string id = mount["mountpoint_id"].as<std::string>();
    if (id.empty()) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    return KvcsEfcTarget{.mountpoint_index = index, .mountpoint_id = id};
}

}  // namespace

tl::expected<KvcsEfcTarget, ErrorCode> LoadKvcsEfcTarget(
    const std::string& path) {
    try {
        if (path.empty()) return FromEnvironment();
        return FromYaml(path);
    } catch (const std::exception& error) {
        LOG(ERROR) << "Invalid KVCS EFC target configuration: " << error.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
}

}  // namespace mooncake
