// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/common/config.h"

#include <glog/logging.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <limits>
#include <sstream>
#include <string_view>

namespace mooncake {
namespace tent {
namespace {

void collectConfigPaths(const json& node, const std::string& prefix,
                        std::vector<std::string>& paths) {
    // A default-constructed Config has a null root and represents an empty
    // configuration whose callers rely entirely on defaults.
    if (prefix.empty() && node.is_null()) return;
    if (!node.is_object()) {
        paths.push_back(prefix);
        return;
    }
    if (node.empty()) {
        if (!prefix.empty()) paths.push_back(prefix);
        return;
    }

    for (auto it = node.begin(); it != node.end(); ++it) {
        std::string path = prefix.empty() ? it.key() : prefix + "/" + it.key();
        collectConfigPaths(it.value(), path, paths);
    }
}

}  // namespace

Status Config::load(const std::string& content) {
    std::lock_guard<std::mutex> lock(mutex_);
    try {
        config_data_ = json::parse(content);
        return Status::OK();
    } catch (const json::parse_error& e) {
        // what() includes the last input token, which may contain credentials.
        return Status::InvalidArgument("Invalid JSON: parse error " +
                                       std::to_string(e.id) + " at byte " +
                                       std::to_string(e.byte) + LOC_MARK);
    } catch (const json::exception& e) {
        return Status::InvalidArgument("Invalid JSON: parse error " +
                                       std::to_string(e.id) + LOC_MARK);
    } catch (const std::exception&) {
        return Status::InvalidArgument("Invalid JSON: parsing failed" LOC_MARK);
    }
}

Status Config::loadFile(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return Status::InvalidArgument(
            std::string("Cannot open config file: ") + file_path + LOC_MARK);
    }
    std::string content((std::istreambuf_iterator<char>(ifs)),
                        std::istreambuf_iterator<char>());
    return load(content);
}

std::string Config::dump(int indent) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return config_data_.dump(indent);
}

bool Config::dumpSubtree(const std::string& key_path, std::string* out) const {
    if (!out || key_path.empty()) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    const json* node = &config_data_;
    std::string::size_type start = 0;
    bool nested_found = true;
    while (start < key_path.size()) {
        auto pos = key_path.find(kDelimiter, start);
        auto segment = key_path.substr(start, pos - start);
        start = (pos == std::string::npos) ? key_path.size() : pos + 1;
        if (segment.empty()) continue;
        auto it = node->find(segment);
        if (it == node->end()) {
            nested_found = false;
            break;
        }
        node = &(*it);
    }
    if (nested_found && !node->is_null()) {
        *out = node->dump();
        return true;
    }
    auto flat_it = config_data_.find(key_path);
    if (flat_it != config_data_.end() && !flat_it->is_null()) {
        *out = flat_it->dump();
        return true;
    }
    return false;
}

std::shared_ptr<const Config> Config::freeze() const {
    auto frozen = std::make_shared<Config>();
    std::lock_guard<std::mutex> lock(mutex_);
    frozen->config_data_ = config_data_;
    return frozen;
}

std::vector<std::string> Config::paths() const {
    std::vector<std::string> paths;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        collectConfigPaths(config_data_, "", paths);
    }
    std::sort(paths.begin(), paths.end());
    paths.erase(std::unique(paths.begin(), paths.end()), paths.end());
    return paths;
}

static inline const char* getEnvWithFallback(const char* primary,
                                             const char* fallback,
                                             const char* extra = nullptr) {
    for (const char* name : {primary, fallback, extra}) {
        if (!name) continue;
        const char* val = std::getenv(name);
        if (val != nullptr && val[0] != '\0') return val;
    }
    return nullptr;
}

static inline void setStringConfigWithFallback(Config& config,
                                               const char* primary,
                                               const char* fallback,
                                               const std::string& config_key,
                                               const char* extra = nullptr) {
    const char* val = getEnvWithFallback(primary, fallback, extra);
    if (val) config.set(config_key, std::string(val));
}

static inline void setBoolConfigWithFallback(Config& config,
                                             const char* primary,
                                             const char* fallback,
                                             const std::string& config_key) {
    const char* val = getEnvWithFallback(primary, fallback);
    if (!val) return;
    config.set(config_key,
               ConfigHelper::parseBool(val, config.get(config_key, false)));
}

static inline void setBoundedIntConfigWithFallback(
    Config& config, const char* primary, const char* fallback,
    const std::string& config_key, int64_t min_val, int64_t max_val) {
    const char* val = getEnvWithFallback(primary, fallback);
    if (!val) return;
    try {
        size_t parsed = 0;
        long long int_val = std::stoll(val, &parsed);
        if (parsed != std::strlen(val) || int_val < min_val ||
            int_val > max_val) {
            LOG(WARNING) << "Invalid value '" << val << "' for " << primary
                         << "/" << fallback << " (expected [" << min_val << ", "
                         << max_val << "]), ignoring";
            return;
        }
        config.set(config_key, int_val);
    } catch (const std::exception&) {
        LOG(WARNING) << "Invalid integer '" << val << "' for " << primary << "/"
                     << fallback << ", ignoring";
    }
}

static inline void setConfig(Config& config, const std::string& env_key,
                             const std::string& config_key) {
    const char* val = std::getenv(env_key.c_str());
    if (val) config.setFromString(config_key, std::string(val));
}

// Bool env vars: setFromString() stores "1" as int, so get(..., false) misses
// it.
static inline void setBoolConfig(Config& config, const std::string& env_key,
                                 const std::string& config_key) {
    const char* val = std::getenv(env_key.c_str());
    if (!val) return;
    config.set(config_key,
               ConfigHelper::parseBool(val, config.get(config_key, false)));
}

// Like setConfig, but parses the env value as a comma-separated list and
// stores it as a string array. Empty/whitespace-only items are dropped so a
// trailing comma or spaces around names are tolerated (e.g. "mlx5_0, mlx5_1").
static void setArrayConfig(
    Config& config, ConfigResolver& resolver, const char* env_key,
    const TentConfigKeys::ReportedKey<std::vector<std::string>>& config_key) {
    const char* val = resolver.env.get(env_key);
    if (!val) return;
    std::vector<std::string> items;
    std::stringstream ss(val);
    std::string item;
    while (std::getline(ss, item, ',')) {
        item.erase(0, item.find_first_not_of(" \t"));
        item.erase(item.find_last_not_of(" \t") + 1);
        if (!item.empty()) items.push_back(item);
    }
    resolver.observe(config_key, env_key,
                     items.empty() ? json(val) : json(items));
    if (!items.empty()) {
        config.set(config_key.path, items);
        resolver.select(config_key, env_key);
    }
}

namespace {
using ForceMode = TransportConfig::ForceMode;

ForceMode forceMode(const Config& config) {
    const auto& keys = TentConfigKeys::all();
    if (config.get(keys.force_fabric.path, false)) return ForceMode::Fabric;
    if (config.get(keys.force_tcp.path, false)) return ForceMode::Tcp;
    return ForceMode::None;
}

// ConfigHelper callers and engine construction share the same writes.
void setForceMode(Config& config, ForceMode mode, const std::string& provider,
                  ConfigResolver* resolver = nullptr,
                  const char* source = "derived") {
    const bool tcp = mode == ForceMode::Tcp;
    const auto* linked =
        std::string_view(source) == "MC_FORCE_TCP" ? source : "derived";
    const auto& keys = TentConfigKeys::all();
    auto set = [&](const auto& key, bool value, const char* origin) {
        config.set(key.path, value);
        if (resolver) resolver->select(key, origin);
    };
    set(keys.force_tcp, tcp, tcp ? source : linked);
    set(keys.force_fabric, !tcp, tcp ? linked : source);
    set(keys.transportEnable(TCP), tcp, linked);
    set(keys.transportEnable(RDMA), false, linked);
    set(keys.transportEnable(HP_TCP), false, linked);
    set(keys.transportEnable(FABRIC), !tcp, linked);
    if (!tcp) {
        set(keys.transportEnable(SHM), false, linked);
        config.set("transports/fabric/provider", provider);
    }
}
}  // namespace

TentConfigKeys::TentConfigKeys() {
    transport_enables_.reserve(kSupportedTransportTypes - 1);
    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        const auto type = static_cast<TransportType>(i);
        const auto* name =
            type == AscendDirect ? "ascend_direct" : transportTypeName(type);
        // HP TCP reads its whole object with dumpSubtree().
        transport_enables_.emplace_back(
            *this, std::string("transports/") + name + "/enable",
            TransportConfig::defaultEnabled(type),
            type == HP_TCP ? "transports/hp_tcp" : "");
    }
}

const TentConfigKeys& TentConfigKeys::all() {
    static const TentConfigKeys keys;
    return keys;
}

bool TransportConfig::defaultEnabled(TransportType type) {
    return type != SHM && type != HP_TCP && type != UB && type != GDS &&
           type != HYLINK && type != MEMFABRIC;
}

TransportConfig TransportConfig::fromConfig(const Config& config, bool hp_tcp,
                                            bool enable_mnnvl,
                                            ConfigResolver& resolver) {
    TransportConfig result;
    const auto& keys = TentConfigKeys::all();
    const bool fabric = resolver.get(config, keys.force_fabric);
    const bool tcp = resolver.get(config, keys.force_tcp);
    if (fabric)
        result.force_mode = ForceMode::Fabric;
    else if (tcp)
        result.force_mode = ForceMode::Tcp;
    result.enable_mnnvl = enable_mnnvl;
    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        const auto type = static_cast<TransportType>(i);
        const auto& key = keys.transportEnable(type);
        if (type == HP_TCP)
            result.enabled[i] = hp_tcp;
        else {
            result.enabled[i] = resolver.tryGet(config, key);
            if (!result.enabled[i]) resolver.selectDefault(key);
        }
        resolver.resolve(key, result.isEnabled(type));
    }
    return result;
}

void ConfigHelper::forceTcp(Config& config) {
    setForceMode(config, ForceMode::Tcp, "");
}

void ConfigHelper::forceFabric(Config& config, const std::string& provider) {
    setForceMode(config, ForceMode::Fabric, provider);
}

void TransportConfig::applyForce(Config& config, const Config& caller,
                                 ConfigResolver& resolver) {
    const auto requested = forceMode(caller);
    const bool env_tcp = resolver.env.get("MC_FORCE_TCP") != nullptr;
    // A caller request wins over the document. A final MC_FORCE_TCP must
    // preserve the caller's Fabric provider, devices and SHM writebacks.
    const auto mode =
        requested != ForceMode::None ? requested : forceMode(config);
    if (requested == ForceMode::Fabric &&
        caller.contains("transports/fabric/devices"))
        config.set("transports/fabric/devices",
                   caller.getArray<std::string>("transports/fabric/devices"));
    if (mode != ForceMode::None &&
        (!env_tcp || requested == ForceMode::Fabric)) {
        const auto provider =
            requested == ForceMode::Fabric &&
                    caller.contains("transports/fabric/provider")
                ? caller.get("transports/fabric/provider", "")
                : config.get("transports/fabric/provider", "auto");
        setForceMode(
            config, mode, provider, &resolver,
            requested != ForceMode::None ? "caller_config" : "MC_TENT_CONF");
    }
    if (env_tcp) {
        resolver.observe(TentConfigKeys::all().force_tcp, "MC_FORCE_TCP", true);
        setForceMode(config, ForceMode::Tcp, "", &resolver, "MC_FORCE_TCP");
        LOG(INFO)
            << "MC_FORCE_TCP is set, forcing TENT memory transfers to use TCP";
    }
}

const char* ConfigEnvironment::get(const char* name) {
    auto [it, first] = values_.try_emplace(name);
    if (first) {
        if (const char* value = std::getenv(name)) it->second = value;
    }
    return it->second ? it->second->c_str() : nullptr;
}

namespace {
const json* lookup(const json& document, const std::string& path) {
    json::json_pointer pointer("/" + path);
    return document.contains(pointer) ? &document.at(pointer) : nullptr;
}

// Unmigrated subtrees retain their original representation.
void normalizeAliases(json& doc) {
    for (const auto& field : TentConfigKeys::all().fields()) {
        const auto& path =
            field.alias_path.empty() ? field.path : field.alias_path;
        if (path.find('/') == std::string::npos) continue;
        auto flat = doc.find(path);
        if (flat == doc.end()) continue;
        auto nested = lookup(doc, path);
        if (!nested || nested->is_null()) {
            json value = std::move(*flat);
            // A usable flat key can coexist with a scalar parent.
            json* parent = &doc;
            size_t start = 0;
            for (auto end = path.find('/'); end != std::string::npos;
                 end = path.find('/', start)) {
                parent = &(*parent)[path.substr(start, end - start)];
                if (!parent->is_object()) *parent = json::object();
                start = end + 1;
            }
            (*parent)[path.substr(start)] = std::move(value);
        }
        doc.erase(path);
    }
}

// JSON merge-patch would delete explicit nulls, changing per-module fallbacks.
void merge(json& base, const json& overlay) {
    if (!base.is_object() || !overlay.is_object()) {
        base = overlay;
        return;
    }
    for (auto it = overlay.begin(); it != overlay.end(); ++it)
        merge(base[it.key()], it.value());
}

// Preserve the non-null fields used by the engine and the classic TE shim.
void restoreCallerSettings(Config& config, const Config& caller,
                           ConfigResolver& resolver) {
    const auto& keys = TentConfigKeys::all();
    auto restoreKey = [&](const auto& key) {
        if (!caller.contains(key.path)) return;
        assert(key.fallback);
        auto value = resolver.tryGet(caller, key);
        config.set(key.path, value.value_or(*key.fallback));
        resolver.select(key, "caller_config");
        if (!value) resolver.selectDefault(key);
    };
    restoreKey(keys.metadata_type);
    restoreKey(keys.metadata_servers);
    restoreKey(keys.local_segment_name);
    restoreKey(keys.rpc_server_hostname);
    restoreKey(keys.rdma_whitelist);
    restoreKey(keys.rdma_enable_notifications);

    // Keep integer strings intact for the RPC parser and the shared Config.
    const auto port = resolver.raw(caller, keys.rpc_server_port);
    if (!port.is_null()) {
        config.set(keys.rpc_server_port.path, port);
        resolver.select(keys.rpc_server_port, "caller_config");
    }

    auto restore = [&](const char* path, bool fallback) {
        if (caller.contains(path)) config.set(path, caller.get(path, fallback));
    };
    restore("transports/ascend_direct/agent_mode", false);
    restore("transports/ascend_direct/store_te_init", false);
    restore("transports/ascend_direct/fabric_mem", false);
    restore("transports/ascend_direct/standalone_pairwise", false);
    restore("transports/memfabric/store_te_init", false);
}

}  // namespace

Status ConfigResolver::prepare(Config& config) {
    Config caller;
    {
        std::lock_guard<std::mutex> lock(config.mutex_);
        caller.config_data_ = config.config_data_;
    }
    Config overlay;
    auto status = ConfigHelper::loadDocument(overlay, env.get("MC_TENT_CONF"));
    try {
        normalizeAliases(caller.config_data_);
        normalizeAliases(overlay.config_data_);
        json merged = caller.config_data_;
        if (!overlay.config_data_.is_null())
            merge(merged, overlay.config_data_);
        if (!merged.is_object() && !merged.is_null())
            return Status::InvalidArgument("TENT config must be a JSON object");
        // Resolve aliases before observing any fields. Expanding a flat
        // sibling can turn a scalar parent into an object.
        for (const auto& field : TentConfigKeys::all().fields()) {
            if (!field.reported) continue;
            const auto& path = field.path;
            auto& trace = traces_[path];
            const auto* input = lookup(caller.config_data_, path);
            const auto* override_value = lookup(overlay.config_data_, path);
            if (input) trace.observe("caller_config", *input);
            if (override_value) trace.observe("MC_TENT_CONF", *override_value);
            const auto* value = lookup(merged, path);
            if (value && !value->is_null())
                trace.source =
                    override_value ? "MC_TENT_CONF" : "caller_config";
        }
        {
            std::lock_guard<std::mutex> lock(config.mutex_);
            config.config_data_ = std::move(merged);
        }
        // Keep caller-visible writes even if the environment was invalid.
        auto applied = ConfigHelper::applyEnvironment(config, *this);
        restoreCallerSettings(config, caller, *this);
        TransportConfig::applyForce(config, caller, *this);
        add("mooncake.engine.implementation", "derived", "tent", "tent");
        return status.ok() ? applied : status;
    } catch (const json::exception&) {
        return Status::InvalidArgument("Invalid TENT configuration structure");
    }
}

std::string ConfigResolver::reportKey(const std::string& path) {
    std::string key = "mooncake.tent.";
    for (char ch : path) {
        if (ch == '.' || ch == '\\') key += '\\';
        key += ch == '/' ? '.' : ch;
    }
    return key;
}

namespace {

json safeValue(const json& value) {
    // Only scalar knobs and device-name lists are part of the report.
    if (value.is_object()) return "<redacted>";
    if (value.is_array()) {
        for (const auto& item : value)
            if (!item.is_string() || safeValue(item) != item)
                return "<redacted>";
    }
    if (value.is_string()) {
        const auto& text = value.get_ref<const std::string&>();
        // Never echo a URI, credentials or a serialized document, even
        // when a malformed input appears only in history.
        if (text.find("://") != std::string::npos ||
            text.find_first_of("@={}\"\r\n") != std::string::npos ||
            (text.find('[') != std::string::npos &&
             text.find(':') == std::string::npos))
            return "<redacted>";
    }
    return value;
}

}  // namespace

void ConfigResolver::add(const std::string& key, const std::string& source,
                         const json& resolved, const json& effective,
                         const char* reason, json history, json devices) {
    json entry = {{"source", source},
                  {"resolved", safeValue(resolved)},
                  {"effective", safeValue(effective)}};
    if (effective.is_null() || effective != resolved)
        entry["reason"] = reason ? reason : "unavailable";
    if (!history.empty()) {
        for (auto& input : history) input["value"] = safeValue(input["value"]);
        entry["history"] = std::move(history);
    }
    if (!devices.empty()) {
        for (auto& device : devices) {
            device["device"] = safeValue(device["device"]);
            device["effective"] = safeValue(device["effective"]);
        }
        std::sort(devices.begin(), devices.end(),
                  [](const json& a, const json& b) {
                      return a.at("device") < b.at("device");
                  });
        entry["devices"] = std::move(devices);
    }
    settings_[key] = std::move(entry);
}

std::string ConfigResolver::freezeReport() const {
    return json{{"schema_version", 1}, {"settings", settings_}}.dump(
        -1, ' ', false, json::error_handler_t::replace);
}

bool ConfigResolver::configuredPath(const std::string& path) const {
    auto it = traces_.find(path);
    return it != traces_.end() && (!it->second.inputs.empty() ||
                                   it->second.source != "native_default");
}

void ConfigResolver::record(TransportType type, bool installed) {
    const auto& key = TentConfigKeys::all().transportEnable(type);
    if (installed || configured(key))
        record(key, installed, "transport_not_installed");
    const auto prefix = key.path.substr(0, key.path.rfind('/') + 1);
    for (auto it = traces_.lower_bound(prefix); it != traces_.end(); ++it) {
        auto& [path, field] = *it;
        if (!path.starts_with(prefix)) break;
        if (path == key.path) continue;
        if (installed) {
            if (!field.devices.empty())
                recordDevices(path, std::move(field.devices));
            continue;
        }

        // Installation may have stopped at any point, even before parsing.
        // Discard partial observations and retain only explicit inputs.
        field.devices = nullptr;
        if (field.inputs.empty()) continue;
        if (field.resolved) {
            recordResult(path, nullptr, "inactive", {});
        } else {
            add(reportKey(path), field.source, nullptr, nullptr, "inactive",
                field.inputs);
        }
    }
}

void ConfigResolver::recordDevices(const std::string& path, json devices) {
    json details = json::array();
    json common;
    std::string reason;
    bool missing = false;
    bool heterogeneous = false;
    for (auto& item : devices) {
        const auto& value = item.at("effective");
        if (value.is_null()) {
            missing = true;
        } else if (common.is_null()) {
            common = value;
            reason = item.value("reason", "");
        } else if (value != common) {
            heterogeneous = true;
        }
        details.push_back(std::move(item));
    }

    // Missing evidence cannot erase a known difference between devices.
    if (heterogeneous)
        recordResult(path, nullptr, "heterogeneous_devices",
                     std::move(details));
    else if (missing)
        recordResult(path, nullptr, "unavailable", std::move(details));
    else
        recordResult(path, common, reason.empty() ? nullptr : reason.c_str(),
                     std::move(details));
}

void ConfigResolver::recordResult(const std::string& path,
                                  const json& effective, const char* reason,
                                  json devices) {
    if (effective.is_null() && reason &&
        std::string_view(reason) == "inactive" && !configuredPath(path))
        return;
    const auto& field = traces_[path];
    if (!field.resolved) {
        LOG(ERROR) << "Missing resolution for TENT setting " << path;
        return;
    }
    const auto& resolved = *field.resolved;
    if (resolved.is_null()) {
        assert(effective.is_null() && reason &&
               std::string_view(reason) == "inactive");
        add(reportKey(path), field.source, resolved, effective, reason,
            field.inputs);
        return;
    }
    json history = json::array();
    if (field.fallback && field.source != "native_default")
        history.push_back(
            {{"source", "native_default"}, {"value", *field.fallback}});
    // Keep the input order, including equal values from different sources.
    // RPC integer strings are lossless. Keep raw metrics environment
    // text and the original values of lossy casts.
    const auto& keys = TentConfigKeys::all();
    const bool rpc = path == keys.rpc_server_threads.path ||
                     path == keys.rpc_server_port.path;
    for (const auto& input : field.inputs) {
        if (input.at("source") == field.source &&
            (rpc || input.at("value") == resolved))
            continue;
        history.push_back(input);
    }
    add(reportKey(path), field.source, resolved, effective, reason,
        std::move(history), std::move(devices));
}

void ConfigHelper::forceMnnvlEgm(Config& config) {
    // Store policy: store_egm is the Store EGM transport contract.
    // transports/mnnvl/require_fabric stays an independent TENT policy: it
    // also makes every MNNVL registration strict (exportable EGM with a
    // FABRIC handle) and disables MNNVL failover, which an engine that still
    // registers plain host buffers would fail. Store verifies its own exports
    // after registration and treats store_egm install failures as fatal.
    config.set("transports/mnnvl/store_egm", true);
    config.set("transports/mnnvl/enable", true);
    config.set("transports/mnnvl/egm", true);
    config.set("transports/mnnvl/egm_strict", true);
    config.set("transports/nvlink/handle_type", "fabric");
    config.set("transports/nvlink/host_register", true);
    for (const char* name : {"tcp", "hp_tcp", "rdma", "shm", "nvlink", "ub",
                             "fabric", "ascend_direct", "sunrise_link", "tpu",
                             "mlu", "xpu", "mpcomm", "hylink", "memfabric"}) {
        config.set(std::string("transports/") + name + "/enable", false);
    }
    config.set("max_failover_attempts", 0);
    config.set("enable_auto_failover_on_poll", false);
    // A stream drain cannot fence requests still waiting in an admission queue.
    config.set("enable_runtime_queue", false);
    config.set("enable_progress_worker", false);
}

Status ConfigHelper::loadFromEnv(Config& config) {
    ConfigResolver resolver;
    auto status = loadDocument(config, resolver.env.get("MC_TENT_CONF"));
    auto overrides = applyEnvironment(config, resolver);
    TransportConfig::applyForce(config, Config{}, resolver);
    return status.ok() ? overrides : status;
}

Status ConfigHelper::loadDocument(Config& config, const char* conf_str) {
    Status status = Status::OK();
    if (conf_str && *conf_str != '\0') {
        std::string conf(conf_str);
        bool is_file = false;
        try {
            is_file = std::filesystem::exists(conf);
        } catch (const std::filesystem::filesystem_error& e) {
            LOG(WARNING) << "Failed to check MC_TENT_CONF as a file: "
                         << e.code().message() << ", treating as JSON string";
        }
        if (is_file) {
            status = config.loadFile(conf);
            if (!status.ok()) {
                LOG(WARNING)
                    << "Failed to load config file from MC_TENT_CONF=" << conf
                    << ": " << status.ToString();
            } else {
                LOG(INFO) << "Loaded tent config from file: " << conf;
            }
        } else {
            status = config.load(conf);
            if (!status.ok()) {
                LOG(WARNING)
                    << "Failed to parse MC_TENT_CONF: " << status.ToString();
            }
        }
    }

    return status;
}

Status ConfigHelper::applyEnvironment(Config& config,
                                      ConfigResolver& resolver) {
    const auto& keys = TentConfigKeys::all();
    auto apply = [&](const char* name, const auto& key) {
        if (const auto* value = resolver.env.get(name)) {
            config.setFromString(key.path, value);
            resolver.observe(key, name, resolver.raw(config, key));
            resolver.select(key, name);
        }
    };
    apply("MOONCAKE_LOCAL_HOSTNAME", keys.rpc_server_hostname);
    setBoolConfig(config, "MC_MNNVL_EGM", "transports/mnnvl/egm");
    // Fail closed on malformed new controls instead of silently disabling them.
    for (const auto& entry :
         {std::pair{"MC_MNNVL_REQUIRE_FABRIC",
                    "transports/mnnvl/require_fabric"},
          std::pair{"MC_MNNVL_COMPLETION_EVENT_POOL",
                    "transports/mnnvl/completion_event_pool"}}) {
        const char* value = std::getenv(entry.first);
        if (!value) continue;
        std::string normalized(value);
        std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                       [](unsigned char c) { return std::tolower(c); });
        if (normalized != "true" && normalized != "false" &&
            normalized != "1" && normalized != "0" && normalized != "yes" &&
            normalized != "no" && normalized != "on" && normalized != "off") {
            return Status::InvalidArgument(std::string("Invalid boolean: ") +
                                           entry.first);
        }
        config.set(entry.second, parseBool(normalized));
    }
    if (const char* mode = std::getenv("MC_MNNVL_SYNC_MODE"))
        config.set("transports/mnnvl/sync_mode", std::string(mode));
    setConfig(config, "MC_RDMA_BIND_ADDRESS", "transports/rdma/bind_address");
    apply("MC_NUM_CQ_PER_CTX", keys.rdma_num_cq_list);
    setConfig(config, "MC_NUM_COMP_CHANNELS_PER_CTX",
              "transports/rdma/device/num_comp_channels");
    apply("MC_IB_PORT", keys.rdma_port);
    apply("MC_GID_INDEX", keys.rdma_gid_index);
    apply("NCCL_IB_GID_INDEX", keys.rdma_gid_index);
    apply("MC_MAX_CQE_PER_CTX", keys.rdma_max_cqe);
    setConfig(config, "MC_MAX_EP_PER_CTX",
              "transports/rdma/endpoint/endpoint_store_cap");
    apply("MC_NUM_QP_PER_EP", keys.rdma_qp_mul_factor);
    apply("MC_MAX_SGE", keys.rdma_max_sge);
    apply("MC_MAX_WR", keys.rdma_max_qp_wr);
    apply("MC_TENT_RDMA_SIGNAL_INTERVAL", keys.rdma_signal_interval);
    setConfig(config, "MC_MAX_INLINE",
              "transports/rdma/endpoint/max_inline_bytes");
    setConfig(config, "MC_PKEY_INDEX", "transports/rdma/endpoint/pkey_index");
    apply("MC_MTU", keys.rdma_path_mtu);
    setConfig(config, "MC_IB_TC", "transports/rdma/endpoint/traffic_class");
    setConfig(config, "MC_IB_SL", "transports/rdma/endpoint/service_level");
    setConfig(config, "MC_IB_PCI_RELAXED_ORDERING",
              "transports/rdma/pci_relaxed_ordering");
    apply("MC_WORKERS_PER_CTX", keys.rdma_num_workers);
    apply("MC_SLICE_SIZE", keys.rdma_block_size);
    setConfig(config, "MC_RETRY_CNT",
              "transports/rdma/workers/max_retry_count");
    setBoolConfig(config, "MC_DISABLE_GPU_DIRECT_RDMA",
                  "transports/rdma/disable_gpu_direct_rdma");
    setBoolConfig(config, "MC_LOG_RDMA_SLICE_AFFINITY",
                  "transports/rdma/log_slice_affinity");
    setBoolConfig(config, "MC_STRICT_LOCAL_NUMA",
                  "transports/rdma/strict_local_numa");
    // Same-name remote NIC affinity. Workers read this key when selecting.
    setBoolConfig(config, "MC_ENABLE_DEST_DEVICE_AFFINITY",
                  "transports/rdma/dest_device_affinity");
    // The other RDMA affinity knobs only exist in the classic transport.
    // Warn instead of silently ignoring them under TENT.
    for (const char* env :
         {"MC_ENABLE_HCA_PEER_AFFINITY", "MC_NIC_PEER_AFFINITY",
          "MC_RDMA_WRITE_PREFER_DEST_NIC"}) {
        if (std::getenv(env)) {
            LOG(WARNING) << env
                         << " is ignored: TENT only supports "
                            "MC_ENABLE_DEST_DEVICE_AFFINITY";
        }
    }
    // Restrict which RDMA NICs the engine discovers/uses (comma-separated
    // device names). MC_TE_FILTERS is an allow-list — same name and semantics
    // as the legacy Transfer Engine's device whitelist, so a single env works
    // across both engines. MC_TE_FILTERS_EXCLUDE is a deny-list (new; the
    // legacy engine has no deny-list). Unset = discover all (default).
    // Consumed by filterInfiniBandDevices() in the platform probes.
    setArrayConfig(config, resolver, "MC_TE_FILTERS", keys.rdma_whitelist);
    setArrayConfig(config, resolver, "MC_TE_FILTERS_EXCLUDE",
                   keys.rdma_blacklist);
    // Classic TE custom topology file path. Maps into TENT config so the same
    // MC_CUSTOM_TOPO_JSON works under MC_USE_TENT. Inline
    // topology/priority_matrix in MC_TENT_CONF still takes precedence.
    setConfig(config, "MC_CUSTOM_TOPO_JSON", "topology/custom_json_path");
    // TENT RPC server io_context threads. TCP SendData/RecvData copies are
    // offloaded onto the blocking executor; this pool still reads the RPC
    // attachments. When TCP is enabled and this key is unset, the engine
    // defaults to several threads so concurrent bulk transfers are not
    // serialized on one io_context.
    apply("MC_TENT_RPC_THREADS", keys.rpc_server_threads);
    // io_uring staging pool: pinned host slots allocated once at install()
    // for requests that need a bounce buffer (device memory or unaligned
    // host memory). The size keys only apply when pinned_staging is on.
    setBoolConfig(config, "MC_IOURING_PINNED_STAGING",
                  "transports/io_uring/pinned_staging");
    setConfig(config, "MC_IOURING_STAGING_SLOT_KB",
              "transports/io_uring/staging_slot_kb");
    setConfig(config, "MC_IOURING_STAGING_SLOTS",
              "transports/io_uring/staging_slots");
    // Ascend Direct transport env vars (MC_ASCEND_* with ASCEND_* fallback).
    setBoundedIntConfigWithFallback(
        config, "MC_ASCEND_TRANSFER_TIMEOUT", "ASCEND_TRANSFER_TIMEOUT",
        "transports/ascend_direct/transfer_timeout_ms", 1,
        std::numeric_limits<int32_t>::max());
    setBoundedIntConfigWithFallback(
        config, "MC_ASCEND_BASE_PORT", "ASCEND_BASE_PORT",
        "transports/ascend_direct/base_port", 1024, 65535 - 100);
    setBoundedIntConfigWithFallback(
        config, "MC_ASCEND_THREAD_POOL_SIZE", "ASCEND_THREAD_POOL_SIZE",
        "transports/ascend_direct/thread_pool_size", 1, 32);
    setStringConfigWithFallback(config, "MC_ASCEND_RDMA_TC", "ASCEND_RDMA_TC",
                                "transports/ascend_direct/rdma_tc",
                                "HCCL_RDMA_TC");
    setStringConfigWithFallback(config, "MC_ASCEND_RDMA_SL", "ASCEND_RDMA_SL",
                                "transports/ascend_direct/rdma_sl",
                                "HCCL_RDMA_SL");
    setStringConfigWithFallback(config, "MC_ASCEND_LOCAL_COMM_RES",
                                "ASCEND_LOCAL_COMM_RES",
                                "transports/ascend_direct/local_comm_res");
    setStringConfigWithFallback(
        config, "MC_ASCEND_GLOBAL_RESOURCE_CONFIG",
        "ASCEND_GLOBAL_RESOURCE_CONFIG",
        "transports/ascend_direct/global_resource_config");
    if (config.get("transports/ascend_direct/store_te_init", false)) {
        setBoolConfigWithFallback(config, "MC_ASCEND_ENABLE_USE_FABRIC_MEM",
                                  "ASCEND_ENABLE_USE_FABRIC_MEM",
                                  "transports/ascend_direct/fabric_mem");
    }
    setBoolConfigWithFallback(config, "MC_ASCEND_USE_SHMEM", "ASCEND_USE_SHMEM",
                              "transports/ascend_direct/use_shmem");
    setBoolConfigWithFallback(config, "MC_ASCEND_STANDALONE_PAIRWISE",
                              "ASCEND_STANDALONE_PAIRWISE",
                              "transports/ascend_direct/standalone_pairwise");
    return Status::OK();
}

Status parseMnnvlConfig(const Config& config, MnnvlConfig& options) {
    MnnvlConfig parsed;
    const auto paths = config.paths();
    auto configured = [&](const char* key) {
        return std::binary_search(paths.begin(), paths.end(), std::string(key));
    };
    auto read_bool = [&](const char* key, bool& value) -> Status {
        std::string text;
        if (!config.dumpSubtree(key, &text)) {
            if (configured(key))
                return Status::InvalidArgument(std::string(key) +
                                               " must be boolean");
            return Status::OK();
        }
        if (text != "true" && text != "false")
            return Status::InvalidArgument(std::string(key) +
                                           " must be boolean");
        value = text == "true";
        return Status::OK();
    };
    CHECK_STATUS(
        read_bool("transports/mnnvl/require_fabric", parsed.require_fabric));
    CHECK_STATUS(read_bool("transports/mnnvl/completion_event_pool",
                           parsed.completion_event_pool));
    std::string text;
    if (config.dumpSubtree("transports/mnnvl/completion_event_pool_capacity",
                           &text)) {
        auto value = json::parse(text);
        if (!value.is_number_integer() ||
            (!value.is_number_unsigned() && value.get<int64_t>() < 0) ||
            value.get<uint64_t>() > 1048576)
            return Status::InvalidArgument(
                "MNNVL event pool capacity must be an integer in [0, 1048576]");
        parsed.completion_event_pool_capacity = value.get<size_t>();
    } else if (configured("transports/mnnvl/completion_event_pool_capacity")) {
        return Status::InvalidArgument(
            "MNNVL event pool capacity must be an integer");
    }
    const auto mode = config.get("transports/mnnvl/sync_mode", "cpu_block");
    if ((configured("transports/mnnvl/sync_mode") &&
         config.get<json>("transports/mnnvl/sync_mode", json()).type() !=
             json::value_t::string) ||
        (mode != "cpu_block" && mode != "gpu_wait"))
        return Status::InvalidArgument(
            "MNNVL sync_mode must be cpu_block or gpu_wait");
    parsed.gpu_wait = mode == "gpu_wait";
    if (parsed.gpu_wait) {
        bool queue_enabled = false;
        CHECK_STATUS(read_bool("enable_runtime_queue", queue_enabled));
        if (queue_enabled)
            return Status::InvalidArgument(
                "MNNVL gpu_wait requires direct caller-thread dispatch "
                "(enable_runtime_queue=false)");
    }
    parsed.egm_enabled = config.get("transports/mnnvl/egm", false);
    if (parsed.require_fabric) {
        CHECK_STATUS(read_bool("transports/mnnvl/egm", parsed.egm_enabled));
        bool enabled = true, force_tcp = false;
        CHECK_STATUS(read_bool("transports/mnnvl/enable", enabled));
        CHECK_STATUS(read_bool("transports/force_tcp", force_tcp));
        if (!enabled || force_tcp ||
            (configured("transports/nvlink/handle_type") &&
             config.get<json>("transports/nvlink/handle_type", json()) !=
                 json("fabric")))
            return Status::InvalidArgument(
                "Strict MNNVL requires enabled MNNVL and FABRIC handles "
                "without force_tcp");
    }
    options = parsed;
    return Status::OK();
}

std::optional<bool> ConfigHelper::tryParseBool(const std::string& str) {
    std::string lower_str = str;
    std::transform(lower_str.begin(), lower_str.end(), lower_str.begin(),
                   [](unsigned char c) { return std::tolower(c); });

    if (lower_str == "true" || lower_str == "1" || lower_str == "yes" ||
        lower_str == "on") {
        return true;
    } else if (lower_str == "false" || lower_str == "0" || lower_str == "no" ||
               lower_str == "off") {
        return false;
    }
    return std::nullopt;
}

std::optional<int> ConfigHelper::tryParseInt(const std::string& str) {
    try {
        size_t parsed = 0;
        int value = std::stoi(str, &parsed);
        if (parsed != str.size()) return std::nullopt;
        return value;
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

std::optional<uint16_t> ConfigHelper::tryParsePort(const std::string& str) {
    auto port = tryParseInt(str);
    if (!port || *port <= 0 || *port > std::numeric_limits<uint16_t>::max())
        return std::nullopt;
    return static_cast<uint16_t>(*port);
}

bool ConfigHelper::parseBool(const std::string& str, bool default_value) {
    if (auto value = tryParseBool(str)) return *value;
    LOG(WARNING) << "Invalid boolean value, using default: " << default_value;
    return default_value;
}

int ConfigHelper::parseInt(const std::string& str, int default_value) {
    if (auto value = tryParseInt(str)) return *value;
    LOG(WARNING) << "Invalid integer value, using default: " << default_value;
    return default_value;
}

uint16_t ConfigHelper::parsePort(const std::string& str,
                                 uint16_t default_value) {
    if (auto value = tryParsePort(str)) return *value;
    LOG(WARNING) << "Invalid port (expected 1-65535), using default: "
                 << default_value;
    return default_value;
}

std::vector<double> ConfigHelper::parseDoubleArray(const std::string& str) {
    std::vector<double> result;
    std::stringstream ss(str);
    std::string item;

    while (std::getline(ss, item, ',')) {
        try {
            // Trim whitespace
            item.erase(0, item.find_first_not_of(" \t"));
            item.erase(item.find_last_not_of(" \t") + 1);

            if (!item.empty()) {
                double value = std::stod(item);
                if (value > 0) {
                    result.push_back(value);
                }
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Failed to parse double value '" << item
                         << "': " << e.what();
        }
    }

    // Sort the result
    std::sort(result.begin(), result.end());

    return result;
}

}  // namespace tent
}  // namespace mooncake
