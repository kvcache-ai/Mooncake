
#include "conductor/kvevent/config.h"

#include <glog/logging.h>
#include <json/json.h>
#include <yaml-cpp/yaml.h>

#include <cmath>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <set>

#include "conductor/common/utils.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "integer_parser.h"

namespace mooncake::conductor::kvevent {

namespace {

std::string DefaultConductorConfigPath() {
    const char* home = std::getenv("HOME");
    if (home == nullptr || home[0] == '\0') {
        return "~/.mooncake/conductor_config.json";
    }
    return std::string(home) + "/.mooncake/conductor_config.json";
}

Json::Value YamlScalarToJson(const YAML::Node& node) {
    const auto& scalar = node.Scalar();
    const auto& tag = node.Tag();
    // yaml-cpp marks quoted and block scalars with the non-specific "!" tag.
    if (tag == "!" || tag == "tag:yaml.org,2002:str") return scalar;

    const bool implicit = tag == "?";
    if (implicit || tag == "tag:yaml.org,2002:int") {
        constexpr IntegerParseOptions options{.allow_leading_plus = true};
        if (auto value = TryParseInteger<Json::Int64>(scalar, options)) {
            return *value;
        }
        if (auto value = TryParseInteger<Json::UInt64>(scalar, options)) {
            return *value;
        }
    }
    if (implicit || tag == "tag:yaml.org,2002:bool") {
        if (scalar == "true" || scalar == "True" || scalar == "TRUE") {
            return true;
        }
        if (scalar == "false" || scalar == "False" || scalar == "FALSE") {
            return false;
        }
    }
    if (implicit || tag == "tag:yaml.org,2002:float") {
        double value = 0;
        if (YAML::convert<double>::decode(node, value) &&
            std::isfinite(value)) {
            return value;
        }
    }
    if (tag == "tag:yaml.org,2002:null" &&
        (scalar.empty() || scalar == "~" || scalar == "null" ||
         scalar == "Null" || scalar == "NULL")) {
        return {};
    }
    if (implicit) return scalar;

    throw YAML::RepresentationException(node.Mark(),
                                        "unsupported or invalid scalar tag");
}

Json::Value YamlToJson(const YAML::Node& node, size_t& remaining_nodes,
                       size_t depth = 0) {
    // Conversion expands YAML aliases. Bound both depth and total expansion.
    if (depth > 64 || remaining_nodes == 0) {
        throw YAML::RepresentationException(node.Mark(),
                                            "YAML config is too complex");
    }
    --remaining_nodes;

    if (node.IsNull()) return {};
    if (node.IsScalar()) return YamlScalarToJson(node);
    if (node.IsSequence()) {
        Json::Value array(Json::arrayValue);
        for (const auto& item : node) {
            array.append(YamlToJson(item, remaining_nodes, depth + 1));
        }
        return array;
    }

    Json::Value object(Json::objectValue);
    for (const auto& item : node) {
        if (!item.first.IsScalar()) {
            throw YAML::RepresentationException(item.first.Mark(),
                                                "expected a scalar map key");
        }
        const auto& key = item.first.Scalar();
        if (object.isMember(key)) {
            throw YAML::RepresentationException(item.first.Mark(),
                                                "duplicate key: " + key);
        }
        object[key] = YamlToJson(item.second, remaining_nodes, depth + 1);
    }
    return object;
}

Json::Value ReadConfigDocument(std::istream& in, const std::string& path) {
    const bool yaml = path.ends_with(".yaml") || path.ends_with(".yml");
    std::string error;
    if (yaml) {
        try {
            const auto documents = YAML::LoadAll(in);
            if (documents.size() == 1 && documents.front().IsMap()) {
                size_t remaining_nodes = 1 << 20;
                return YamlToJson(documents.front(), remaining_nodes);
            }
            error = "expected a single YAML mapping";
        } catch (const YAML::Exception& exception) {
            error = exception.what();
        }
    } else {
        Json::CharReaderBuilder builder;
        Json::Value config;
        if (Json::parseFromStream(builder, in, &config, &error)) {
            if (config.isObject()) return config;
            error = "expected a JSON object";
        }
    }

    LOG(ERROR) << "Failed to parse " << (yaml ? "YAML" : "JSON")
               << " config path=" << path << " error=" << error;
    std::exit(1);
}

std::string JsonString(const Json::Value& obj, const char* key) {
    if (obj.isMember(key) && obj[key].isString()) {
        return obj[key].asString();
    }
    return "";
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

bool ParseHashProfile(const Json::Value& raw,
                      common::ResolvedHashProfile* profile,
                      std::string* error) {
    if (!raw.isMember("hash_profile")) {
        *error = "hash_profile is required";
        return false;
    }
    const Json::Value& value = raw["hash_profile"];
    if (!value.isObject()) {
        *error = "hash_profile must be an object";
        return false;
    }

    static const std::set<std::string> kAllowedProfileFields = {
        "algorithm", "index_projection", "python_hash_seed", "strategy"};
    for (const std::string& name : value.getMemberNames()) {
        if (!kAllowedProfileFields.contains(name)) {
            *error = "unsupported hash_profile field: " + name;
            return false;
        }
    }

    common::HashProfileConfig source;
    const auto require_string = [&](const char* field, std::string* out) {
        if (!value.isMember(field)) {
            *error = std::string(field) + " is required";
            return false;
        }
        if (!value[field].isString()) {
            *error = std::string(field) + " must be a string";
            return false;
        }
        *out = value[field].asString();
        return true;
    };
    if (!require_string("strategy", &source.strategy) ||
        !require_string("algorithm", &source.algorithm) ||
        !require_string("index_projection", &source.index_projection)) {
        return false;
    }

    // SGLang does not use a Python seed; a supplied value must still be text.
    const bool sglang =
        source.strategy == "sglang" || source.strategy == "sglang_bigram";
    if ((!sglang || value.isMember("python_hash_seed")) &&
        !require_string("python_hash_seed", &source.python_hash_seed)) {
        return false;
    }

    // Resolve (and therefore derive) the recipe-specific root while parsing
    // the immutable static configuration.  No service is returned until this
    // succeeds, so callers cannot subscribe with an unresolved/forged root.
    *error = prefixindex::ResolveHashProfile(source, profile);
    return error->empty();
}

bool ParseCacheGroup(const Json::Value& raw,
                     std::optional<int64_t>* cache_group) {
    if (!raw.isMember("cache_group") || raw["cache_group"].isNull()) {
        cache_group->reset();
        return true;
    }
    const Json::Value& value = raw["cache_group"];
    int64_t parsed = 0;
    if (value.type() == Json::intValue) {
        parsed = value.asInt64();
    } else if (value.type() == Json::uintValue &&
               value.asUInt64() <= static_cast<Json::UInt64>(
                                       std::numeric_limits<int64_t>::max())) {
        parsed = static_cast<int64_t>(value.asUInt64());
    } else {
        return false;
    }
    if (parsed != 0) {
        return false;
    }
    *cache_group = parsed;
    return true;
}

}  // namespace

std::vector<StaticServiceConfig> ParseConfig(
    int* http_server_port, int* rpc_server_port, size_t* max_blocks_per_context,
    ConductorRuntimeOptions* runtime_options) {
    const std::string config_path =
        common::LoadEnv("CONDUCTOR_CONFIG_PATH", DefaultConductorConfigPath());

    std::ifstream in(config_path, std::ios::binary);
    if (!in) {
        // Warn and continue with empty service list (do not exit).
        LOG(WARNING) << "Unable to open config file; continuing with empty "
                        "service list. path="
                     << config_path;
        return {};
    }

    const Json::Value cfg = ReadConfigDocument(in, config_path);

    // An absent http_server_port field leaves the port as 0.
    *http_server_port =
        cfg.isMember("http_server_port") && cfg["http_server_port"].isNumeric()
            ? cfg["http_server_port"].asInt()
            : 0;

    // An absent rpc_server_port field keeps the caller's incoming value, so
    // the compiled-in default stays in effect; an explicit 0 disables the
    // RPC channel.
    if (cfg.isMember("rpc_server_port") && cfg["rpc_server_port"].isNumeric()) {
        *rpc_server_port = cfg["rpc_server_port"].asInt();
    }

    // An absent max_blocks_per_context field keeps the caller's incoming
    // value, so the compiled-in default stays in effect; 0 disables capacity
    // eviction. Anything else is a misconfiguration worth stopping on, since
    // the index would otherwise run with a capacity nobody asked for.
    if (max_blocks_per_context != nullptr &&
        cfg.isMember("max_blocks_per_context")) {
        int64_t parsed = 0;
        if (!JsonInt64(cfg["max_blocks_per_context"], &parsed) || parsed < 0) {
            LOG(ERROR) << "Invalid max_blocks_per_context; expected a "
                          "non-negative integer (0 disables eviction)";
            std::exit(1);
        }
        *max_blocks_per_context = static_cast<size_t>(parsed);
    }

    const auto parse_optional_bool = [&](const char* field, bool* out) {
        if (!cfg.isMember(field)) {
            return;
        }
        if (!cfg[field].isBool()) {
            LOG(ERROR) << "Invalid " << field << "; expected a boolean";
            std::exit(1);
        }
        if (out != nullptr) {
            *out = cfg[field].asBool();
        }
    };
    parse_optional_bool(
        "require_vllm_metrics_for_mamba",
        runtime_options != nullptr
            ? &runtime_options->require_vllm_metrics_for_mamba
            : nullptr);
    parse_optional_bool(
        "require_sglang_server_info",
        runtime_options != nullptr ? &runtime_options->require_sglang_server_info
                                   : nullptr);

    std::vector<StaticServiceConfig> services;
    const Json::Value& instances = cfg["kvevent_instance"];
    if (instances.isObject()) {
        for (const auto& name : instances.getMemberNames()) {
            const Json::Value& raw = instances[name];
            if (!raw.isObject()) {
                continue;
            }

            const auto publisher_kind =
                common::ParsePublisherKind(JsonString(raw, "type"));
            if (!publisher_kind.has_value()) {
                LOG(ERROR) << "Unknown service type type="
                           << JsonString(raw, "type");
                continue;
            }

            common::ServiceConfig svc;
            svc.endpoint = JsonString(raw, "endpoint");
            svc.replay_endpoint = JsonString(raw, "replay_endpoint");
            svc.publisher_kind = *publisher_kind;
            svc.model_name = JsonString(raw, "modelname");
            if (raw.isMember("lora_name") && !raw["lora_name"].isString()) {
                LOG(ERROR) << "Invalid lora_name stream_key=" << name;
                continue;
            }
            svc.lora_name = JsonString(raw, "lora_name");
            if (raw.isMember("tenant_id") && !raw["tenant_id"].isString()) {
                LOG(ERROR) << "Invalid tenant_id stream_key=" << name;
                continue;
            }
            svc.tenant_id = JsonString(raw, "tenant_id");
            if (svc.tenant_id.empty()) {
                svc.tenant_id = "default";
            }
            if (raw.isMember("instance_id")) {
                if (!raw["instance_id"].isString() ||
                    raw["instance_id"].asString().empty()) {
                    LOG(ERROR) << "Invalid instance_id stream_key=" << name;
                    continue;
                }
                svc.instance_id = raw["instance_id"].asString();
            } else {
                svc.instance_id = name;
            }
            if (!raw.isMember("block_size") ||
                !JsonInt64(raw["block_size"], &svc.block_size)) {
                LOG(ERROR) << "Invalid block_size instance_id=" << name;
                continue;
            }
            int64_t dp_rank = 0;
            if (!raw.isMember("dp_rank") ||
                !JsonInt64(raw["dp_rank"], &dp_rank) || dp_rank < 0 ||
                dp_rank > std::numeric_limits<int>::max()) {
                LOG(ERROR) << "Invalid dp_rank instance_id=" << name;
                continue;
            }
            svc.dp_rank = static_cast<int>(dp_rank);
            if (!ParseCacheGroup(raw, &svc.cache_group)) {
                LOG(ERROR) << "Invalid cache_group instance_id=" << name;
                continue;
            }
            std::string profile_error;
            if (!ParseHashProfile(raw, &svc.hash_profile, &profile_error)) {
                LOG(ERROR) << "Invalid hash_profile stream_key=" << name
                           << " error=" << profile_error;
                continue;
            }
            std::optional<std::string> engine_http_base_url;
            if (svc.publisher_kind != common::PublisherKind::kMooncake &&
                raw.isMember("engine_http_base_url")) {
                engine_http_base_url = JsonString(raw, "engine_http_base_url");
            }
            services.push_back(
                {std::move(svc), std::move(engine_http_base_url)});
        }
    }

    return services;
}

}  // namespace mooncake::conductor::kvevent
