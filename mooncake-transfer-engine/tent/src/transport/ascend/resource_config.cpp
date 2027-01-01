// Copyright 2026 KVCache.AI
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

#include "tent/transport/ascend/resource_config.h"

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <utility>
#include <exception>
#include <limits>
#include <random>
#include <stdexcept>

#include <glog/logging.h>
#include <acl/acl.h>

#include "tent/common/types.h"
#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake {
namespace tent {
namespace {

constexpr int32_t kPortRange = 100;
constexpr int32_t kMaxPortAttempts = 500;
constexpr int32_t kMinListenPort = 1024;
constexpr int32_t kMaxListenPort = 65535;
constexpr const char* kStoreKey = "store";
constexpr const char* kFabricKey = "fabric_memory";
constexpr const char* kFabricFlatPrefix = "fabric_memory.";
constexpr const char* kRocePrefix = "roce:";
constexpr const char* kCommResourceConfigKey = "comm_resource_config";
constexpr const char* kNicTopoPathKey = "nic_topo_path";
constexpr const char* kNicTopoPathFlatKey =
    "comm_resource_config.nic_topo_path";

using json = nlohmann::json;

bool EnvFlagIsOne(const char* value) {
    return value && std::strcmp(value, "1") == 0;
}

int32_t ParseEnvInt(const char* name, int32_t fallback) {
    const char* raw = std::getenv(name);
    if (!raw || raw[0] == '\0') {
        return fallback;
    }
    try {
        size_t parsed = 0;
        const auto value = std::stoll(raw, &parsed);
        if (parsed != std::strlen(raw) ||
            value < std::numeric_limits<int32_t>::min() ||
            value > std::numeric_limits<int32_t>::max()) {
            throw std::out_of_range("integer range");
        }
        return static_cast<int32_t>(value);
    } catch (const std::exception&) {
        LOG(WARNING) << name << " is not a valid integer: " << raw;
        return fallback;
    }
}

int32_t ParseEnvIntWithFallback(const char* primary, const char* fallback,
                                int32_t default_val) {
    const char* raw = std::getenv(primary);
    if (raw != nullptr && raw[0] != '\0') {
        return ParseEnvInt(primary, default_val);
    }
    return fallback != nullptr ? ParseEnvInt(fallback, default_val)
                               : default_val;
}

bool ParseEnvBoolFlagWithFallback(const char* primary, const char* fallback) {
    const char* raw = GetAscendEnv(primary, fallback);
    if (raw == nullptr || raw[0] == '\0') {
        return false;
    }
    return ConfigHelper::parseBool(raw, false);
}

bool ValidBasePort(int32_t base_port) {
    return base_port >= kMinListenPort &&
           base_port <= kMaxListenPort - kPortRange;
}

std::string EnvOrEmpty(const char* name) {
    const char* raw = std::getenv(name);
    return raw ? std::string(raw) : std::string();
}

std::string EnvOrEmptyWithFallback(const char* primary, const char* fallback) {
    const char* raw = GetAscendEnv(primary, fallback);
    return raw ? std::string(raw) : std::string();
}

bool HasRoceProtocolDesc(const json& root) {
    json protocol;
    if (root.contains("comm_resource_config.protocol_desc")) {
        protocol = root["comm_resource_config.protocol_desc"];
    } else if (root.contains("comm_resource_config") &&
               root["comm_resource_config"].is_object() &&
               root["comm_resource_config"].contains("protocol_desc")) {
        protocol = root["comm_resource_config"]["protocol_desc"];
    } else {
        return false;
    }
    auto is_roce = [](const std::string& desc) {
        return desc.rfind(kRocePrefix, 0) == 0;
    };
    if (protocol.is_string()) {
        return is_roce(protocol.get<std::string>());
    }
    if (protocol.is_array()) {
        for (const auto& item : protocol) {
            if (item.is_string() && is_roce(item.get<std::string>())) {
                return true;
            }
        }
    }
    return false;
}

bool HasFabricMemory(const json& root) {
    if (!root.is_object()) {
        return false;
    }
    if (root.contains(kFabricKey)) {
        return true;
    }
    for (auto it = root.begin(); it != root.end(); ++it) {
        const auto& key = it.key();
        if (key.rfind(kFabricFlatPrefix, 0) == 0) {
            return true;
        }
    }
    return false;
}

json ParseResourceJson(const std::string& raw) {
    if (raw.empty()) {
        return json();
    }
    json parsed = json::parse(raw, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return json();
    }
    return parsed;
}

// HIXL's OPTION_GLOBAL_RESOURCE_CONFIG expects a JSON object (for example
// {"comm_resource_config":{"protocol_desc":"roce:device"}}). A non-empty value
// that is not a JSON object (a bare token such as "hccs:device", an array, or a
// scalar) can never be honored by HIXL, so drop it with a warning instead of
// forwarding garbage that HIXL silently ignores and that hides the operator's
// misconfiguration.
std::string ValidateGlobalResourceConfig(const std::string& resolved) {
    if (resolved.empty()) {
        return resolved;
    }
    json parsed = json::parse(resolved, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        LOG(WARNING)
            << "[AscendTE] Ignoring GlobalResourceConfig: expected a JSON "
               "object such as "
               R"({"comm_resource_config":{"protocol_desc":"roce:device"}})"
               ", got: "
            << resolved;
        return {};
    }
    return resolved;
}

std::string ResolveGlobalResourceConfig(const std::string& raw,
                                        bool store_te_init) {
    if (raw.empty()) {
        return {};
    }
    json root = json::parse(raw, nullptr, false);
    if (root.is_discarded() || !root.is_object() || !root.contains(kStoreKey)) {
        return raw;
    }
    if (store_te_init) {
        return root[kStoreKey].dump();
    }
    json normal = root;
    normal.erase(kStoreKey);
    return normal.dump();
}

// True when comm_resource_config.nic_topo_path is set to a non-empty string,
// accepting either the flat key or the nested comm_resource_config object.
// An explicit empty string counts as "not configured" (matching HIXL).
bool NicTopoPathIsSet(const json& root) {
    if (!root.is_object()) {
        return false;
    }
    auto flat = root.find(kNicTopoPathFlatKey);
    if (flat != root.end() && flat->is_string() &&
        !flat->get<std::string>().empty()) {
        return true;
    }
    auto comm = root.find(kCommResourceConfigKey);
    if (comm != root.end() && comm->is_object()) {
        auto nested = comm->find(kNicTopoPathKey);
        if (nested != comm->end() && nested->is_string() &&
            !nested->get<std::string>().empty()) {
            return true;
        }
    }
    return false;
}

}  // namespace

const char* GetAscendEnv(const char* primary, const char* fallback) {
    const char* raw = primary != nullptr ? std::getenv(primary) : nullptr;
    if (raw != nullptr && raw[0] != '\0') {
        return raw;
    }
    return fallback != nullptr ? std::getenv(fallback) : nullptr;
}

bool ParseEnvEnabled(const char* name) {
    return EnvFlagIsOne(std::getenv(name));
}

bool ParseEnvEnabled(const char* primary, const char* fallback) {
    return EnvFlagIsOne(GetAscendEnv(primary, fallback));
}

std::string InjectNicTopoPathFromCustomTopoTent(
    const std::string& resolved_config, const std::string& custom_topo_json) {
    // TE support for configuring HIXL's comm_resource_config.nic_topo_path:
    // the custom topology path is written into it when it is empty.
    if (custom_topo_json.empty()) {
        return resolved_config;
    }

    json root;
    if (resolved_config.empty()) {
        root = json::object();
    } else {
        root = json::parse(resolved_config, nullptr, false);
        if (root.is_discarded() || !root.is_object()) {
            LOG(WARNING)
                << "Cannot inject custom topology path into "
                   "comm_resource_config.nic_topo_path: GlobalResourceConfig "
                   "is not a JSON object";
            return resolved_config;
        }
    }

    // An explicitly configured nic_topo_path always wins over the custom
    // topology path.
    if (NicTopoPathIsSet(root)) {
        return resolved_config;
    }

    // Prefer the nested form when comm_resource_config already exists so HIXL
    // sees a single representation; drop any stale flat key in that case
    // (mirrors WithHixlListenPort).
    auto comm = root.find(kCommResourceConfigKey);
    if (comm != root.end() && comm->is_object()) {
        (*comm)[kNicTopoPathKey] = custom_topo_json;
        root.erase(kNicTopoPathFlatKey);
    } else {
        root[kNicTopoPathFlatKey] = custom_topo_json;
    }
    LOG(INFO) << "[AscendTE] comm_resource_config.nic_topo_path is empty, "
                 "injecting custom topology path: "
              << custom_topo_json;
    return root.dump();
}

AscendDirectOptions LoadAscendDirectOptions(
    const std::shared_ptr<Config>& conf) {
    AscendDirectOptions options;
    options.store_te_init =
        conf && conf->get("transports/ascend_direct/store_te_init", false);
    options.agent_mode =
        conf && conf->get("transports/ascend_direct/agent_mode", false);

    options.transfer_timeout_ms = kAscendDefaultTransferTimeoutMs;
    if (conf &&
        conf->contains("transports/ascend_direct/transfer_timeout_ms")) {
        options.transfer_timeout_ms = static_cast<int32_t>(
            conf->get("transports/ascend_direct/transfer_timeout_ms",
                      static_cast<long long>(kAscendDefaultTransferTimeoutMs)));
    } else {
        options.transfer_timeout_ms = ParseEnvIntWithFallback(
            "MC_ASCEND_TRANSFER_TIMEOUT", "ASCEND_TRANSFER_TIMEOUT",
            options.transfer_timeout_ms);
    }
    if (options.transfer_timeout_ms <= 0) {
        options.transfer_timeout_ms = kAscendDefaultTransferTimeoutMs;
    }

    if (conf && conf->contains("transports/ascend_direct/base_port")) {
        options.base_port = static_cast<int32_t>(
            conf->get("transports/ascend_direct/base_port",
                      static_cast<long long>(kAscendDefaultBasePort)));
    } else {
        options.base_port = ParseEnvIntWithFallback(
            "MC_ASCEND_BASE_PORT", "ASCEND_BASE_PORT", kAscendDefaultBasePort);
    }
    if (!ValidBasePort(options.base_port)) {
        LOG(WARNING)
            << "Invalid MC_ASCEND_BASE_PORT/ASCEND_BASE_PORT/base_port="
            << options.base_port << ", using " << kAscendDefaultBasePort;
        options.base_port = kAscendDefaultBasePort;
    }

    int32_t thread_pool_size =
        static_cast<int32_t>(kAscendDefaultThreadPoolSize);
    if (conf && conf->contains("transports/ascend_direct/thread_pool_size")) {
        thread_pool_size = static_cast<int32_t>(
            conf->get("transports/ascend_direct/thread_pool_size",
                      static_cast<long long>(kAscendDefaultThreadPoolSize)));
    } else {
        thread_pool_size = ParseEnvIntWithFallback("MC_ASCEND_THREAD_POOL_SIZE",
                                                   "ASCEND_THREAD_POOL_SIZE",
                                                   thread_pool_size);
    }
    if (thread_pool_size < 1 ||
        static_cast<size_t>(thread_pool_size) > kAscendMaxThreadPoolSize) {
        LOG(WARNING) << "Invalid MC_ASCEND_THREAD_POOL_SIZE/"
                        "ASCEND_THREAD_POOL_SIZE/thread_pool_size="
                     << thread_pool_size << ", using "
                     << kAscendDefaultThreadPoolSize;
        options.thread_pool_size = kAscendDefaultThreadPoolSize;
    } else {
        options.thread_pool_size = static_cast<size_t>(thread_pool_size);
    }

    if (conf) {
        options.rdma_tc = conf->get("transports/ascend_direct/rdma_tc", "");
        options.rdma_sl = conf->get("transports/ascend_direct/rdma_sl", "");
    }
    if (options.rdma_tc.empty()) {
        options.rdma_tc =
            EnvOrEmptyWithFallback("MC_ASCEND_RDMA_TC", "ASCEND_RDMA_TC");
    }
    if (options.rdma_tc.empty()) {
        options.rdma_tc = EnvOrEmpty("HCCL_RDMA_TC");
    }
    if (options.rdma_sl.empty()) {
        options.rdma_sl =
            EnvOrEmptyWithFallback("MC_ASCEND_RDMA_SL", "ASCEND_RDMA_SL");
    }
    if (options.rdma_sl.empty()) {
        options.rdma_sl = EnvOrEmpty("HCCL_RDMA_SL");
    }

    std::string local_comm;
    if (conf && conf->contains("transports/ascend_direct/local_comm_res")) {
        local_comm = conf->get("transports/ascend_direct/local_comm_res", "");
    }
    if (local_comm.empty()) {
        local_comm = EnvOrEmptyWithFallback("MC_ASCEND_LOCAL_COMM_RES",
                                            "ASCEND_LOCAL_COMM_RES");
    }
    options.local_comm_res =
        local_comm.empty() ? kDefaultLocalCommRes : local_comm;

    std::string raw_resource;
    if (conf &&
        conf->contains("transports/ascend_direct/global_resource_config")) {
        raw_resource =
            conf->get("transports/ascend_direct/global_resource_config", "");
    }
    if (raw_resource.empty()) {
        raw_resource =
            EnvOrEmptyWithFallback("MC_ASCEND_GLOBAL_RESOURCE_CONFIG",
                                   "ASCEND_GLOBAL_RESOURCE_CONFIG");
    }
    options.global_resource_config = ValidateGlobalResourceConfig(
        ResolveGlobalResourceConfig(raw_resource, options.store_te_init));

    bool conf_fabric =
        conf && conf->get("transports/ascend_direct/fabric_mem", false);
    json resolved = ParseResourceJson(options.global_resource_config);
    // Store isolation: the TENT shim copies fabric_mem onto Config only when
    // this engine is a Store TE. P2P TENT in the same process does not inherit
    // (MC_)ASCEND_ENABLE_USE_FABRIC_MEM unless store_te_init is set on this
    // Config.
    options.use_fabric_mem =
        conf_fabric ||
        (options.store_te_init &&
         ParseEnvBoolFlagWithFallback("MC_ASCEND_ENABLE_USE_FABRIC_MEM",
                                      "ASCEND_ENABLE_USE_FABRIC_MEM")) ||
        HasFabricMemory(resolved);

    if (conf && conf->contains("transports/ascend_direct/use_shmem")) {
        options.use_shmem =
            conf->get("transports/ascend_direct/use_shmem", false);
    } else {
        options.use_shmem = ParseEnvBoolFlagWithFallback("MC_ASCEND_USE_SHMEM",
                                                         "ASCEND_USE_SHMEM");
    }

    if (conf &&
        conf->contains("transports/ascend_direct/standalone_pairwise")) {
        options.standalone_pairwise =
            conf->get("transports/ascend_direct/standalone_pairwise", false);
    } else {
        options.standalone_pairwise = ParseEnvBoolFlagWithFallback(
            "MC_ASCEND_STANDALONE_PAIRWISE", "ASCEND_STANDALONE_PAIRWISE");
    }

    options.roce_mode = ParseEnvEnabled("HCCL_INTRA_ROCE_ENABLE") ||
                        HasRoceProtocolDesc(resolved);
    // TE support for configuring HIXL's nic_topo_path from the custom topology
    // path (topology/custom_json_path). HIXL decides whether to consume it
    // based on protocol_desc.
    const std::string custom_topo_json =
        conf ? conf->get("topology/custom_json_path", std::string())
             : std::string();
    options.global_resource_config = InjectNicTopoPathFromCustomTopoTent(
        options.global_resource_config, custom_topo_json);
    return options;
}

std::map<std::string, std::string> BuildHixlInitOptions(
    const AscendDirectOptions& options) {
    std::map<std::string, std::string> init;
    init["AutoConnect"] = "1";
    init["LocalCommRes"] = options.local_comm_res;
    if (!options.rdma_tc.empty()) {
        init["RdmaTrafficClass"] = options.rdma_tc;
    }
    if (!options.rdma_sl.empty()) {
        init["RdmaServiceLevel"] = options.rdma_sl;
    }
    if (options.use_fabric_mem) {
        init["EnableUseFabricMem"] = "1";
    }
    if (!options.global_resource_config.empty()) {
        init["GlobalResourceConfig"] = options.global_resource_config;
    }
    return init;
}

uint16_t HixlRoceListenPort(uint16_t hixl_port) {
    constexpr int kShift = 10000;
    if (hixl_port <= static_cast<uint16_t>(65535 - kShift)) {
        return static_cast<uint16_t>(hixl_port + kShift);
    }
    return static_cast<uint16_t>(hixl_port - kShift);
}

std::map<std::string, std::string> WithHixlListenPort(
    const std::map<std::string, std::string>& init, uint16_t listen_port) {
    auto out = init;
    json root = json::object();
    auto it = out.find("GlobalResourceConfig");
    if (it != out.end() && !it->second.empty()) {
        json parsed = json::parse(it->second, nullptr, false);
        if (parsed.is_object()) {
            root = std::move(parsed);
        }
    }
    if (root.contains("comm_resource_config") &&
        root["comm_resource_config"].is_object()) {
        root["comm_resource_config"]["listen_port"] =
            static_cast<int>(listen_port);
        root.erase("comm_resource_config.listen_port");
    } else {
        // The environment commonly uses the flat-key form. Replace an
        // existing value instead of leaving two representations with
        // different ports for the HIXL parser to resolve ambiguously.
        root.erase("comm_resource_config.listen_port");
        root["comm_resource_config.listen_port"] =
            static_cast<int>(listen_port);
    }
    out["GlobalResourceConfig"] = root.dump();
    return out;
}

std::string HostIpFromSegmentName(const std::string& segment_name) {
    if (!segment_name.empty() && segment_name.front() == '[') {
        auto end = segment_name.find(']');
        if (end != std::string::npos) {
            return segment_name.substr(1, end - 1);
        }
    }
    auto pos = segment_name.rfind(':');
    if (pos != std::string::npos) {
        return segment_name.substr(0, pos);
    }
    return segment_name;
}

std::string MakeHixlEngineName(const std::string& host_ip, uint16_t port) {
    if (host_ip.find(':') != std::string::npos &&
        (host_ip.empty() || host_ip.front() != '[')) {
        return "[" + host_ip + "]:" + std::to_string(port);
    }
    return host_ip + ":" + std::to_string(port);
}

uint16_t FindHixlListenPort(int32_t base_port, int32_t device_id,
                            const std::vector<uint16_t>& excluded_ports) {
    if (device_id < 0 || !ValidBasePort(base_port)) {
        LOG(ERROR) << "Invalid HIXL port range: base_port=" << base_port
                   << ", device_id=" << device_id;
        return 0;
    }
    int32_t physical_dev_id = device_id;
    if (aclrtGetPhyDevIdByLogicDevId(device_id, &physical_dev_id) !=
        ACL_ERROR_NONE) {
        physical_dev_id = device_id;
    }
    static std::random_device rand_gen;
    const int64_t min_port = static_cast<int64_t>(base_port) +
                             static_cast<int64_t>(physical_dev_id) * kPortRange;
    const int64_t max_port =
        static_cast<int64_t>(base_port) +
        (static_cast<int64_t>(physical_dev_id) + 1) * kPortRange - 1;
    if (min_port < kMinListenPort || max_port > kMaxListenPort) {
        LOG(ERROR) << "HIXL port range exceeds TCP port space: [" << min_port
                   << ", " << max_port << "]";
        return 0;
    }
    LOG(INFO) << "Find HIXL listen port between " << min_port << " and "
              << max_port;
    std::uniform_int_distribution<int64_t> rand_dist(min_port, max_port);
    for (int attempt = 0; attempt < kMaxPortAttempts; ++attempt) {
        const int port = static_cast<int>(rand_dist(rand_gen));
        if (std::find(excluded_ports.begin(), excluded_ports.end(), port) !=
            excluded_ports.end()) {
            continue;
        }
        int sockfd = socket(AF_INET, SOCK_STREAM, 0);
        if (sockfd == -1) {
            continue;
        }
        sockaddr_in bind_address{};
        bind_address.sin_family = AF_INET;
        bind_address.sin_port = htons(static_cast<uint16_t>(port));
        bind_address.sin_addr.s_addr = INADDR_ANY;
        if (bind(sockfd, reinterpret_cast<sockaddr*>(&bind_address),
                 sizeof(bind_address)) < 0) {
            close(sockfd);
            continue;
        }
        close(sockfd);
        return static_cast<uint16_t>(port);
    }
    return 0;
}

std::vector<std::string> ParseHixlNames(const MemorySegmentDesc& detail) {
    auto names_it = detail.device_attrs.find(kHixlNamesAttr);
    if (names_it != detail.device_attrs.end() && !names_it->second.empty()) {
        json parsed = json::parse(names_it->second, nullptr, false);
        if (parsed.is_array()) {
            std::vector<std::string> names;
            for (const auto& item : parsed) {
                if (item.is_string()) {
                    names.push_back(item.get<std::string>());
                }
            }
            if (!names.empty()) {
                return names;
            }
        }
    }
    auto name_it = detail.device_attrs.find(kHixlNameAttr);
    if (name_it != detail.device_attrs.end() && !name_it->second.empty()) {
        return {name_it->second};
    }
    return {};
}

std::vector<int32_t> ParseHixlPhysicalIds(const MemorySegmentDesc& detail) {
    auto it = detail.device_attrs.find(kHixlPhysicalIdsAttr);
    if (it == detail.device_attrs.end() || it->second.empty()) {
        return {};
    }
    json parsed = json::parse(it->second, nullptr, false);
    if (!parsed.is_array()) {
        return {};
    }
    std::vector<int32_t> ids;
    ids.reserve(parsed.size());
    for (const auto& item : parsed) {
        if (!item.is_number_integer()) {
            return {};
        }
        ids.push_back(item.get<int32_t>());
    }
    return ids;
}

const std::string HixlNameResolver::empty_{};

HixlNameResolver::HixlNameResolver(const MemorySegmentDesc& detail) {
    auto boot_it = detail.device_attrs.find(kHixlBootIdAttr);
    if (boot_it != detail.device_attrs.end()) {
        boot_id_ = boot_it->second;
    }
    names_ = ParseHixlNames(detail);
    if (names_.size() <= 1) {
        return;
    }
    physical_ids_ = ParseHixlPhysicalIds(detail);
    if (physical_ids_.size() != names_.size()) {
        physical_ids_.clear();
    }
    ranges_.reserve(detail.buffers.size());
    for (const auto& buf : detail.buffers) {
        size_t name_idx = 0;
        bool resolved = false;
        auto attr = buf.transport_attrs.find(AscendDirect);
        if (attr != buf.transport_attrs.end() && !attr->second.empty()) {
            try {
                size_t pos = 0;
                const auto idx =
                    static_cast<size_t>(std::stoul(attr->second, &pos));
                if (pos == attr->second.size() && idx < names_.size()) {
                    name_idx = idx;
                    resolved = true;
                }
            } catch (const std::exception&) {
            }
        }
        if (!resolved) {
            LocationParser location(buf.location);
            if (location.type() == "npu" && location.index() >= 0) {
                const auto idx = static_cast<size_t>(location.index());
                if (idx < names_.size()) {
                    name_idx = idx;
                }
            }
        }
        ranges_.push_back(BufferRange{buf.addr, buf.length, name_idx});
    }
    uniform_ranges_ = true;
    for (size_t i = 0; i < ranges_.size() && uniform_ranges_; ++i) {
        const uint64_t a0 = ranges_[i].begin;
        const uint64_t a1 =
            a0 <= std::numeric_limits<uint64_t>::max() - ranges_[i].length
                ? a0 + ranges_[i].length
                : std::numeric_limits<uint64_t>::max();
        for (size_t j = i + 1; j < ranges_.size(); ++j) {
            const uint64_t b0 = ranges_[j].begin;
            const uint64_t b1 =
                b0 <= std::numeric_limits<uint64_t>::max() - ranges_[j].length
                    ? b0 + ranges_[j].length
                    : std::numeric_limits<uint64_t>::max();
            const bool overlaps = a0 < b1 && b0 < a1;
            if (overlaps && (ranges_[i].begin != ranges_[j].begin ||
                             ranges_[i].length != ranges_[j].length)) {
                uniform_ranges_ = false;
                break;
            }
        }
    }
}

namespace {
bool RangeCovers(uint64_t begin, uint64_t length, uint64_t offset,
                 size_t request_length) {
    if (request_length == 0) {
        return offset >= begin && offset - begin < length;
    }
    return offset >= begin && request_length <= length &&
           offset - begin <= length - request_length;
}
}  // namespace

void HixlNameResolver::CoveringNameIndices(uint64_t dest_addr, size_t length,
                                           std::vector<size_t>& out) const {
    out.clear();
    if (names_.empty()) {
        return;
    }
    if (names_.size() == 1) {
        out.push_back(0);
        return;
    }
    if (out.capacity() < names_.size()) {
        out.reserve(names_.size());
    }
    for (const auto& range : ranges_) {
        if (RangeCovers(range.begin, range.length, dest_addr, length) &&
            range.name_idx < names_.size() &&
            std::find(out.begin(), out.end(), range.name_idx) == out.end()) {
            out.push_back(range.name_idx);
        }
    }
}

std::vector<size_t> HixlNameResolver::CoveringNameIndices(uint64_t dest_addr,
                                                          size_t length) const {
    std::vector<size_t> found;
    CoveringNameIndices(dest_addr, length, found);
    return found;
}

const std::string& HixlNameResolver::NameAt(size_t index) const {
    if (index >= names_.size()) {
        return empty_;
    }
    return names_[index];
}

int32_t HixlNameResolver::PhysicalIdAt(size_t index) const {
    if (index >= physical_ids_.size()) {
        return -1;
    }
    return physical_ids_[index];
}

const std::string& HixlNameResolver::Resolve(uint64_t dest_addr) const {
    if (names_.empty()) {
        return empty_;
    }
    if (names_.size() == 1) {
        return names_.front();
    }
    for (const auto& range : ranges_) {
        if (dest_addr >= range.begin &&
            dest_addr - range.begin < range.length) {
            return names_[range.name_idx];
        }
    }
    return names_.front();
}

std::string ResolveRemoteHixlName(const MemorySegmentDesc& detail,
                                  uint64_t dest_addr) {
    auto names = ParseHixlNames(detail);
    if (names.empty()) {
        return {};
    }
    if (names.size() == 1) {
        return names.front();
    }
    for (const auto& buf : detail.buffers) {
        if (dest_addr < buf.addr || dest_addr - buf.addr >= buf.length) {
            continue;
        }
        auto attr = buf.transport_attrs.find(AscendDirect);
        if (attr != buf.transport_attrs.end() && !attr->second.empty()) {
            try {
                size_t pos = 0;
                const auto idx =
                    static_cast<size_t>(std::stoul(attr->second, &pos));
                if (pos == attr->second.size() && idx < names.size()) {
                    return names[idx];
                }
            } catch (const std::exception&) {
            }
        }
        LocationParser location(buf.location);
        if (location.type() == "npu" && location.index() >= 0) {
            const auto idx = static_cast<size_t>(location.index());
            if (idx < names.size()) {
                return names[idx];
            }
        }
        return names.front();
    }
    return names.front();
}

}  // namespace tent
}  // namespace mooncake
