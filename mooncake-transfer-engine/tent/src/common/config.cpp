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
#include <optional>
#include <sstream>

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

// Only an explicit selection involving BareX needs to combine the caller's
// switches with endpoint settings from MC_TENT_CONF.
Status restoreBarexSelection(const Config& caller, Config& config) {
    const auto barex =
        caller.get("transports/barex/enable", std::optional<bool>{});
    if (!barex || (!*barex && !config.get("transports/barex/enable", false)))
        return Status::OK();

    auto transports = config.get("transports", json::object());
    if (!transports.is_object())
        return Status::InvalidArgument("transports must be an object" LOC_MARK);

    bool changed = false;
    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        auto type = static_cast<TransportType>(i);
        const std::string name =
            type == AscendDirect ? "ascend_direct" : transportTypeName(type);
        const std::string path = "transports/" + name;
        json enabled;
        if (type == HP_TCP) {
            // The HP TCP parser reads a whole (possibly flat) subtree. Keep
            // malformed values intact so the parser can diagnose them.
            auto hp = caller.get(path, json());
            if (!hp.contains("enable")) continue;
            enabled = hp["enable"];
            if (!transports.contains(name) || transports[name].is_null())
                transports[name] = config.get(path, json::object());
        } else {
            auto value = caller.get(path + "/enable", std::optional<bool>{});
            if (!value.has_value()) continue;
            enabled = *value;
        }
        auto& section = transports[name];
        if (!section.is_null() && !section.is_object())
            return Status::InvalidArgument(path +
                                           " must be an object" LOC_MARK);
        section["enable"] = enabled;
        changed = true;
    }
    if (changed) config.set("transports", transports);
    return Status::OK();
}

void disableBarex(Config& config) {
    // A forced transport must also work with a non-object BareX section.
    if (!config.get("transports/barex", json::object()).is_object())
        config.set("transports/barex", json::object());
    config.set("transports/barex/enable", false);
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
static inline void setArrayConfig(Config& config, const std::string& env_key,
                                  const std::string& config_key) {
    const char* val = std::getenv(env_key.c_str());
    if (!val) return;
    std::vector<std::string> items;
    std::stringstream ss(val);
    std::string item;
    while (std::getline(ss, item, ',')) {
        item.erase(0, item.find_first_not_of(" \t"));
        item.erase(item.find_last_not_of(" \t") + 1);
        if (!item.empty()) items.push_back(item);
    }
    if (!items.empty()) config.set(config_key, items);
}

void ConfigHelper::forceTcp(Config& config) {
    config.set("transports/force_tcp", true);
    config.set("transports/force_fabric", false);
    config.set("transports/tcp/enable", true);
    config.set("transports/rdma/enable", false);
    disableBarex(config);
    config.set("transports/hp_tcp/enable", false);
    config.set("transports/fabric/enable", false);
}

void ConfigHelper::forceFabric(Config& config, const std::string& provider) {
    // Memory routing is pinned separately; leave file/platform paths available.
    config.set("transports/force_tcp", false);
    config.set("transports/force_fabric", true);
    config.set("transports/tcp/enable", false);
    config.set("transports/rdma/enable", false);
    disableBarex(config);
    config.set("transports/hp_tcp/enable", false);
    config.set("transports/shm/enable", false);
    config.set("transports/fabric/enable", true);
    config.set("transports/fabric/provider", provider);
}

Status ConfigHelper::loadFromEnv(Config& config) {
    const char* conf_str = std::getenv("MC_TENT_CONF");
    Status status = Status::OK();
    if (conf_str && *conf_str != '\0') {
        const auto caller = config.freeze();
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
        if (status.ok()) CHECK_STATUS(restoreBarexSelection(*caller, config));
    }

    // Legacy keys for backward compatibility (MC_* env vars)
    setConfig(config, "MOONCAKE_LOCAL_HOSTNAME", "rpc_server_hostname");
    if (std::getenv("MC_FORCE_TCP")) {
        forceTcp(config);
        LOG(INFO)
            << "MC_FORCE_TCP is set, forcing TENT memory transfers to use TCP";
    }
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
    setConfig(config, "MC_NUM_CQ_PER_CTX",
              "transports/rdma/device/num_cq_list");
    setConfig(config, "MC_NUM_COMP_CHANNELS_PER_CTX",
              "transports/rdma/device/num_comp_channels");
    setConfig(config, "MC_IB_PORT", "transports/rdma/device/port");
    setConfig(config, "MC_GID_INDEX", "transports/rdma/device/gid_index");
    setConfig(config, "NCCL_IB_GID_INDEX", "transports/rdma/device/gid_index");
    setConfig(config, "MC_MAX_CQE_PER_CTX", "transports/rdma/device/max_cqe");
    setConfig(config, "MC_MAX_EP_PER_CTX",
              "transports/rdma/endpoint/endpoint_store_cap");
    setConfig(config, "MC_NUM_QP_PER_EP",
              "transports/rdma/endpoint/qp_mul_factor");
    setConfig(config, "MC_MAX_SGE", "transports/rdma/endpoint/max_sge");
    setConfig(config, "MC_MAX_WR", "transports/rdma/endpoint/max_qp_wr");
    setConfig(config, "MC_TENT_RDMA_SIGNAL_INTERVAL",
              "transports/rdma/endpoint/signal_interval");
    setConfig(config, "MC_MAX_INLINE",
              "transports/rdma/endpoint/max_inline_bytes");
    setConfig(config, "MC_PKEY_INDEX", "transports/rdma/endpoint/pkey_index");
    setConfig(config, "MC_MTU", "transports/rdma/endpoint/path_mtu");
    setConfig(config, "MC_IB_TC", "transports/rdma/endpoint/traffic_class");
    setConfig(config, "MC_IB_SL", "transports/rdma/endpoint/service_level");
    setConfig(config, "MC_IB_PCI_RELAXED_ORDERING",
              "transports/rdma/pci_relaxed_ordering");
    setConfig(config, "MC_WORKERS_PER_CTX",
              "transports/rdma/workers/num_workers");
    setConfig(config, "MC_SLICE_SIZE", "transports/rdma/workers/block_size");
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
    // Restrict which RDMA NICs the engine discovers/uses (comma-separated
    // device names). MC_TE_FILTERS is an allow-list — same name and semantics
    // as the legacy Transfer Engine's device whitelist, so a single env works
    // across both engines. MC_TE_FILTERS_EXCLUDE is a deny-list (new; the
    // legacy engine has no deny-list). Unset = discover all (default).
    // Consumed by filterInfiniBandDevices() in the platform probes.
    setArrayConfig(config, "MC_TE_FILTERS", "topology/rdma_whitelist");
    setArrayConfig(config, "MC_TE_FILTERS_EXCLUDE", "topology/rdma_blacklist");
    // Classic TE custom topology file path. Maps into TENT config so the same
    // MC_CUSTOM_TOPO_JSON works under MC_USE_TENT. Inline
    // topology/priority_matrix in MC_TENT_CONF still takes precedence.
    setConfig(config, "MC_CUSTOM_TOPO_JSON", "topology/custom_json_path");
    // TENT RPC server io_context threads. TCP SendData/RecvData copies are
    // offloaded onto the blocking executor; this pool still reads the RPC
    // attachments. When TCP is enabled and this key is unset, the engine
    // defaults to several threads so concurrent bulk transfers are not
    // serialized on one io_context.
    setConfig(config, "MC_TENT_RPC_THREADS", "rpc_server_threads");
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
    return status;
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

bool ConfigHelper::parseBool(const std::string& str, bool default_value) {
    std::string lower_str = str;
    std::transform(lower_str.begin(), lower_str.end(), lower_str.begin(),
                   [](unsigned char c) { return std::tolower(c); });

    if (lower_str == "true" || lower_str == "1" || lower_str == "yes" ||
        lower_str == "on") {
        return true;
    } else if (lower_str == "false" || lower_str == "0" || lower_str == "no" ||
               lower_str == "off") {
        return false;
    } else {
        LOG(WARNING) << "Invalid boolean value '" << str
                     << "', using default: " << default_value;
        return default_value;
    }
}

int ConfigHelper::parseInt(const std::string& str, int default_value) {
    try {
        size_t parsed = 0;
        int value = std::stoi(str, &parsed);
        if (parsed != str.size()) {
            LOG(WARNING) << "Invalid integer value '" << str
                         << "', using default: " << default_value;
            return default_value;
        }
        return value;
    } catch (const std::exception& e) {
        LOG(WARNING) << "Failed to parse integer '" << str << "': " << e.what()
                     << ", using default: " << default_value;
        return default_value;
    }
}

uint16_t ConfigHelper::parsePort(const std::string& str,
                                 uint16_t default_value) {
    try {
        size_t parsed = 0;
        int port = std::stoi(str, &parsed);
        if (parsed != str.size()) {
            LOG(WARNING) << "Invalid port value '" << str
                         << "', using default: " << default_value;
            return default_value;
        }
        if (port > 0 && port <= 65535) {
            return static_cast<uint16_t>(port);
        } else {
            LOG(WARNING) << "Port " << port
                         << " out of range (1-65535), using default: "
                         << default_value;
            return default_value;
        }
    } catch (const std::exception& e) {
        LOG(WARNING) << "Failed to parse port '" << str << "': " << e.what()
                     << ", using default: " << default_value;
        return default_value;
    }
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
