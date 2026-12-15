// Copyright 2026 Huawei Technologies Co., Ltd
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

#include "transport/ascend_transport/ascend_direct_transport/utils.h"

#include <pthread.h>
#include <sched.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>  // Ubuntu
#else
#include <json/json.h>  // CentOS
#endif

#include "common.h"
#include "config.h"

namespace mooncake {
namespace {
constexpr int32_t kPortRange = 100;
constexpr int32_t kMaxGenPortAttempts = 500;

constexpr const char* kProtocolDescFlatKey =
    "comm_resource_config.protocol_desc";
constexpr const char* kRocePrefix = "roce:";
constexpr const char* kStoreConfigKey = "store";
constexpr const char* kCommResourceConfigKey = "comm_resource_config";
constexpr const char* kNicTopoPathKey = "nic_topo_path";
constexpr const char* kNicTopoPathFlatKey =
    "comm_resource_config.nic_topo_path";
constexpr const char* kCustomTopoJsonEnv = "MC_CUSTOM_TOPO_JSON";

std::string SerializeCompactJson(const Json::Value& value) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, value);
}

bool IsRoceProtocolDesc(const std::string& desc) {
    return desc.size() >= std::strlen(kRocePrefix) &&
           desc.compare(0, std::strlen(kRocePrefix), kRocePrefix) == 0;
}

bool ProtocolDescValueContainsRoce(const Json::Value& value) {
    if (value.isString()) {
        return IsRoceProtocolDesc(value.asString());
    }
    if (value.isArray()) {
        for (const auto& item : value) {
            if (item.isString() && IsRoceProtocolDesc(item.asString())) {
                return true;
            }
        }
    }
    return false;
}

bool ProtocolDescValueContainsExact(const Json::Value& value,
                                    const std::string& expected) {
    if (value.isString()) {
        return value.asString() == expected;
    }
    if (value.isArray()) {
        for (const auto& item : value) {
            if (item.isString() && item.asString() == expected) {
                return true;
            }
        }
    }
    return false;
}

const Json::Value* FindProtocolDescValue(const Json::Value& root) {
    if (root.isMember(kProtocolDescFlatKey)) {
        return &root[kProtocolDescFlatKey];
    }
    if (root.isMember("comm_resource_config") &&
        root["comm_resource_config"].isObject() &&
        root["comm_resource_config"].isMember("protocol_desc")) {
        return &root["comm_resource_config"]["protocol_desc"];
    }
    return nullptr;
}

bool ParseGlobalResourceConfigObject(const char* config_str,
                                     Json::Value& root) {
    if (config_str == nullptr || config_str[0] == '\0') {
        return false;
    }
    Json::CharReaderBuilder builder;
    builder["collectComments"] = false;
    std::string errs;
    const std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    if (!reader->parse(config_str, config_str + std::strlen(config_str), &root,
                       &errs)) {
        LOG(WARNING)
            << "Failed to parse ASCEND_GLOBAL_RESOURCE_CONFIG as JSON: "
            << errs;
        return false;
    }
    if (!root.isObject()) {
        LOG(WARNING) << "ASCEND_GLOBAL_RESOURCE_CONFIG must be a JSON object";
        return false;
    }
    return true;
}

// True when comm_resource_config.nic_topo_path is set to a non-empty string,
// accepting either the flat key or the nested comm_resource_config object.
// An explicit empty string counts as "not configured" (matching HIXL).
bool NicTopoPathIsSet(const Json::Value& root) {
    if (root.isMember(kNicTopoPathFlatKey) &&
        root[kNicTopoPathFlatKey].isString() &&
        !root[kNicTopoPathFlatKey].asString().empty()) {
        return true;
    }
    if (root.isMember(kCommResourceConfigKey) &&
        root[kCommResourceConfigKey].isObject() &&
        root[kCommResourceConfigKey].isMember(kNicTopoPathKey)) {
        const auto& value = root[kCommResourceConfigKey][kNicTopoPathKey];
        return value.isString() && !value.asString().empty();
    }
    return false;
}

bool ObjectSelectsRoceHost(const Json::Value& object) {
    if (!object.isObject()) {
        return false;
    }
    const Json::Value* protocol_desc = FindProtocolDescValue(object);
    return protocol_desc != nullptr &&
           ProtocolDescValueContainsExact(*protocol_desc, "roce:host");
}

}  // namespace

bool IsHcclIntraRoceEnabled() {
    const char* value = std::getenv("HCCL_INTRA_ROCE_ENABLE");
    if (value == nullptr) {
        return false;
    }
    const auto parsed = parseFromString<int32_t>(value);
    return parsed.has_value() && parsed.value() == 1;
}

bool IsRoceModeEnabled() {
    const char* roce_enable_str = std::getenv("HCCL_INTRA_ROCE_ENABLE");
    if (roce_enable_str) {
        if (IsHcclIntraRoceEnabled()) {
            return true;
        }
        LOG(WARNING) << "HCCL_INTRA_ROCE_ENABLE is not valid, value:"
                     << roce_enable_str;
    }
    const char* global_resource_config = getEnvWithFallback(
        "MC_ASCEND_GLOBAL_RESOURCE_CONFIG", "ASCEND_GLOBAL_RESOURCE_CONFIG");
    std::string resolved =
        ResolveAscendGlobalResourceConfig(global_resource_config);
    LOG(INFO) << "[AscendTE] resolved MC_ASCEND_GLOBAL_RESOURCE_CONFIG/"
                 "ASCEND_GLOBAL_RESOURCE_CONFIG (protocol_desc): "
              << (resolved.empty() ? "(none)" : resolved);
    if (HasRoceProtocolDescInGlobalResourceConfig(resolved.c_str())) {
        return true;
    }
    return false;
}

std::string GenAdxlEngineName(const std::string& ip, const uint64_t port) {
    if (globalConfig().use_ipv6) {
        return ("[" + ip + "]") + ":" + std::to_string(port);
    }
    return ip + ":" + std::to_string(port);
}

uint16_t FindAdxlListenPort(int32_t base_port, int32_t device_id,
                            const std::vector<uint16_t>& excluded_ports) {
    int32_t physical_dev_id;
    CHECK_ACL(aclrtGetPhyDevIdByLogicDevId(device_id, &physical_dev_id));
    static std::random_device rand_gen;
    std::uniform_int_distribution rand_dist;
    const int min_port = base_port + physical_dev_id * kPortRange;
    const int max_port = base_port + (physical_dev_id + 1) * kPortRange - 1;
    LOG(INFO) << "Find available between " << min_port << " and " << max_port;
    bool use_ipv6 = globalConfig().use_ipv6;
    int sockfd;
    for (int attempt = 0; attempt < kMaxGenPortAttempts; ++attempt) {
        int port = min_port + rand_dist(rand_gen) % (max_port - min_port + 1);
        if (std::find(excluded_ports.begin(), excluded_ports.end(), port) !=
            excluded_ports.end()) {
            continue;
        }
        sockfd = socket(use_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0);
        if (sockfd == -1) {
            continue;
        }
        struct timeval timeout;
        timeout.tv_sec = 1;
        timeout.tv_usec = 0;
        if (setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                       sizeof(timeout))) {
            close(sockfd);
            sockfd = -1;
            continue;
        }
        sockaddr_storage bind_address_storage;
        memset(&bind_address_storage, 0, sizeof(bind_address_storage));
        auto* bind_addr = reinterpret_cast<sockaddr*>(&bind_address_storage);
        socklen_t addr_len;
        if (use_ipv6) {
            auto* addr6 = reinterpret_cast<sockaddr_in6*>(bind_addr);
            addr6->sin6_family = AF_INET6;
            addr6->sin6_port = htons(port);
            addr6->sin6_addr = IN6ADDR_ANY_INIT;
            addr_len = sizeof(*addr6);
        } else {
            auto* addr4 = reinterpret_cast<sockaddr_in*>(bind_addr);
            addr4->sin_family = AF_INET;
            addr4->sin_port = htons(port);
            addr4->sin_addr.s_addr = INADDR_ANY;
            addr_len = sizeof(*addr4);
        }
        if (bind(sockfd, bind_addr, addr_len) < 0) {
            close(sockfd);
            sockfd = -1;
            continue;
        }
        close(sockfd);
        return port;
    }
    return 0;
}

int SetDeviceAndGetContext(int32_t device_id, aclrtContext* out_context) {
    CHECK_ACL(aclrtSetDevice(device_id));
    CHECK_ACL(aclrtGetCurrentContext(out_context));
    return 0;
}

bool HasRoceProtocolDescInGlobalResourceConfig(const char* config_str) {
    Json::Value root;
    if (!ParseGlobalResourceConfigObject(config_str, root)) {
        return false;
    }
    const Json::Value* protocol_desc = FindProtocolDescValue(root);
    if (protocol_desc == nullptr) {
        return false;
    }
    return ProtocolDescValueContainsRoce(*protocol_desc);
}

bool HasHccsDeviceProtocolDescInGlobalResourceConfig(const char* config_str) {
    Json::Value root;
    if (!ParseGlobalResourceConfigObject(config_str, root)) {
        return false;
    }
    const Json::Value* protocol_desc = FindProtocolDescValue(root);
    if (protocol_desc == nullptr) {
        return false;
    }
    return ProtocolDescValueContainsExact(*protocol_desc, "hccs:device");
}

bool HasRoceHostProtocolDescInGlobalResourceConfig(const char* config_str) {
    Json::Value root;
    if (!ParseGlobalResourceConfigObject(config_str, root)) {
        return false;
    }
    if (ObjectSelectsRoceHost(root)) {
        return true;
    }
    // "store" is a sibling config, not a protocol_desc value. Host segments
    // are allocated after the store-role flag is cleared, so look here too.
    return root.isMember(kStoreConfigKey) &&
           ObjectSelectsRoceHost(root[kStoreConfigKey]);
}

std::string ResolveAscendGlobalResourceConfig(const char* config_str) {
    if (config_str == nullptr || config_str[0] == '\0') {
        return std::string();
    }
    Json::CharReaderBuilder builder;
    builder["collectComments"] = false;
    Json::Value root;
    std::string errs;
    const std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    if (!reader->parse(config_str, config_str + std::strlen(config_str), &root,
                       &errs)) {
        // Not valid JSON: leave it untouched and let adxl reject/handle it.
        return std::string(config_str);
    }
    if (!root.isObject() || !root.isMember(kStoreConfigKey)) {
        // Plain (legacy) config without a "store" override: pass verbatim.
        return std::string(config_str);
    }
    if (globalConfig().ascend_store_te_init) {
        return SerializeCompactJson(root[kStoreConfigKey]);
    }
    Json::Value normal = root;
    normal.removeMember(kStoreConfigKey);
    return SerializeCompactJson(normal);
}

std::string InjectNicTopoPathFromCustomTopoEnvTe(
    const std::string& resolved_config) {
    // TE support for configuring HIXL's comm_resource_config.nic_topo_path:
    // the MC_CUSTOM_TOPO_JSON path is written into it when it is empty.
    const char* custom_topo_json = std::getenv(kCustomTopoJsonEnv);
    if (custom_topo_json == nullptr || custom_topo_json[0] == '\0') {
        return resolved_config;
    }

    Json::Value root;
    if (resolved_config.empty()) {
        root = Json::Value(Json::objectValue);
    } else {
        Json::CharReaderBuilder builder;
        builder["collectComments"] = false;
        std::string errs;
        const std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        if (!reader->parse(resolved_config.c_str(),
                           resolved_config.c_str() + resolved_config.size(),
                           &root, &errs) ||
            !root.isObject()) {
            LOG(WARNING)
                << "Cannot inject MC_CUSTOM_TOPO_JSON into "
                   "comm_resource_config.nic_topo_path: GlobalResourceConfig "
                   "is not a JSON object";
            return resolved_config;
        }
    }

    // An explicitly configured nic_topo_path always wins over
    // MC_CUSTOM_TOPO_JSON.
    if (NicTopoPathIsSet(root)) {
        return resolved_config;
    }

    // Prefer the nested form when comm_resource_config already exists so HIXL
    // sees a single representation; drop any stale flat key in that case
    // (mirrors WithHixlListenPort).
    if (root.isMember(kCommResourceConfigKey) &&
        root[kCommResourceConfigKey].isObject()) {
        root[kCommResourceConfigKey][kNicTopoPathKey] = custom_topo_json;
        root.removeMember(kNicTopoPathFlatKey);
    } else {
        root[kNicTopoPathFlatKey] = custom_topo_json;
    }
    LOG(INFO) << "[AscendTE] comm_resource_config.nic_topo_path is empty, "
                 "injecting MC_CUSTOM_TOPO_JSON: "
              << custom_topo_json;
    return SerializeCompactJson(root);
}

uint16_t AdxlRoceListenPort(uint16_t hixl_port) {
    constexpr int kShift = 10000;
    if (hixl_port <= static_cast<uint16_t>(65535 - kShift)) {
        return static_cast<uint16_t>(hixl_port + kShift);
    }
    return static_cast<uint16_t>(hixl_port - kShift);
}

std::string InjectRoceListenPortIfMissing(const std::string& resolved_config,
                                          uint16_t listen_port) {
    constexpr const char* kListenPortKey = "listen_port";
    constexpr const char* kListenPortFlatKey =
        "comm_resource_config.listen_port";

    Json::Value root;
    if (resolved_config.empty()) {
        root = Json::Value(Json::objectValue);
    } else {
        Json::CharReaderBuilder builder;
        builder["collectComments"] = false;
        std::string errs;
        const std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        if (!reader->parse(resolved_config.c_str(),
                           resolved_config.c_str() + resolved_config.size(),
                           &root, &errs) ||
            !root.isObject()) {
            return resolved_config;
        }
    }

    if (root.isMember(kListenPortFlatKey) &&
        !root[kListenPortFlatKey].isNull()) {
        return resolved_config;
    }
    if (root.isMember(kCommResourceConfigKey) &&
        root[kCommResourceConfigKey].isObject() &&
        root[kCommResourceConfigKey].isMember(kListenPortKey) &&
        !root[kCommResourceConfigKey][kListenPortKey].isNull()) {
        return resolved_config;
    }

    if (root.isMember(kCommResourceConfigKey) &&
        root[kCommResourceConfigKey].isObject()) {
        root[kCommResourceConfigKey][kListenPortKey] =
            static_cast<int>(listen_port);
        root.removeMember(kListenPortFlatKey);
    } else {
        root[kListenPortFlatKey] = static_cast<int>(listen_port);
    }
    return SerializeCompactJson(root);
}

}  // namespace mooncake
