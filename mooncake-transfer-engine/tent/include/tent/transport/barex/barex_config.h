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

#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "tent/common/config.h"
#include "tent/transport/barex/barex_attrs.h"

namespace mooncake::tent::barex {

struct EndpointConfig {
    std::string nic;
    uint16_t port;
};

struct EndpointPlan {
    std::string ip;
    std::vector<EndpointConfig> endpoints;
    // An empty map preserves the single-NIC default for every GPU.
    std::map<int, size_t> gpu_to_endpoint;

    Status parse(const Config& conf) {
        EndpointPlan plan;
        plan.ip = conf.get("transports/barex/ip", "");
        if (!validIp(plan.ip))
            return Status::InvalidArgument("Invalid BareX IPv4 address");

        // Config also accepts slash-delimited keys at the JSON root.
        auto cfg = conf.get("transports/barex", json::object());
        if (!cfg.is_object())
            return Status::InvalidArgument("BareX config must be an object");
        for (const auto* key : {"nic", "port", "endpoints", "gpus"}) {
            const auto path = std::string("transports/barex/") + key;
            if (!cfg.contains(key) && conf.contains(path))
                cfg[key] = conf.get<json>(path, {});
        }
        const bool mapped = cfg.contains("endpoints");
        if (cfg.contains("gpus") ||
            (mapped && (cfg.contains("nic") || cfg.contains("port"))))
            return Status::InvalidArgument(
                "BareX expects nic and port or endpoints with per-NIC gpus");
        const auto entries =
            mapped ? std::move(cfg["endpoints"]) : json::array({cfg});
        if (!entries.is_array() || entries.empty())
            return Status::InvalidArgument(
                "BareX endpoints must be a nonempty array");

        std::set<std::string> nics;
        std::set<uint16_t> ports;
        for (const auto& entry : entries) {
            if (!entry.contains("nic") || !entry["nic"].is_string() ||
                !entry.contains("port") || !entry["port"].is_number_integer())
                return Status::InvalidArgument(
                    "BareX endpoint requires a NIC name and integer port");
            const auto& nic = entry["nic"].get_ref<const std::string&>();
            if (nic.empty() || nic.find_first_of(" \t\r\n") != nic.npos ||
                nic.find('\0') != nic.npos || !nics.insert(nic).second)
                return Status::InvalidArgument(
                    "Invalid or duplicate BareX NIC");
            const auto port = entry["port"].get<uint64_t>();
            if (port == 0 || port > UINT16_MAX ||
                !ports.insert(static_cast<uint16_t>(port)).second)
                return Status::InvalidArgument(
                    "Invalid or duplicate BareX port");
            const auto index = plan.endpoints.size();
            plan.endpoints.push_back({nic, static_cast<uint16_t>(port)});
            if (!mapped) continue;
            if (entry.size() != 3 || !entry.contains("gpus") ||
                !entry["gpus"].is_array() || entry["gpus"].empty())
                return Status::InvalidArgument(
                    "BareX endpoint expects nic, port and nonempty gpus");
            for (const auto& gpu : entry["gpus"]) {
                if (!gpu.is_number_integer() ||
                    gpu.get<uint64_t>() > std::numeric_limits<int>::max())
                    return Status::InvalidArgument("Invalid BareX GPU ordinal");
                const int id = gpu.get<int>();
                if (!plan.gpu_to_endpoint.emplace(id, index).second)
                    return Status::InvalidArgument(
                        "Duplicate BareX GPU ordinal");
            }
        }
        *this = std::move(plan);
        return Status::OK();
    }
};

}  // namespace mooncake::tent::barex
