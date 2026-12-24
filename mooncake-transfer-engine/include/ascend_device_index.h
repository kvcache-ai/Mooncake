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

#ifndef ASCEND_DEVICE_INDEX_H_
#define ASCEND_DEVICE_INDEX_H_

#include <acl/acl.h>

#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

namespace mooncake {

// Kernel boot UUID (/proc/sys/kernel/random/boot_id). Shared across all
// containers and pods running on the same Linux host kernel regardless of
// separate UTS hostnames, Pod IPs, or container /etc/machine-id files, and
// distinct across physical hosts.
inline const std::string& LocalHostBootId() {
    static const std::string kBootId = []() -> std::string {
        FILE* fp = std::fopen("/proc/sys/kernel/random/boot_id", "r");
        if (!fp) {
            return {};
        }
        char buf[64] = {};
        const size_t n = std::fread(buf, 1, sizeof(buf) - 1, fp);
        std::fclose(fp);
        std::string id(buf, n);
        while (!id.empty() && (id.back() == '\n' || id.back() == '\r' ||
                               id.back() == ' ' || id.back() == '\t')) {
            id.pop_back();
        }
        return id;
    }();
    return kBootId;
}

inline bool LooksLikeKernelBootUuid(const std::string& value) {
    if (value.size() != 36) {
        return false;
    }
    for (size_t i = 0; i < value.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (value[i] != '-') {
                return false;
            }
        } else if (!std::isxdigit(static_cast<unsigned char>(value[i]))) {
            return false;
        }
    }
    return true;
}

// Extract the host kernel boot_id prefix from a TENT machine_id formatted as
// "<boot_id>:<etc_machine_id>" (or bare "<boot_id>").
inline std::string ExtractBootIdFromMachineId(const std::string& machine_id) {
    const size_t colon = machine_id.find(':');
    const std::string prefix =
        colon == std::string::npos ? machine_id : machine_id.substr(0, colon);
    return LooksLikeKernelBootUuid(prefix) ? prefix : std::string{};
}

inline bool IsLoopbackHostIp(const std::string& host_ip) {
    return host_ip == "127.0.0.1" || host_ip == "::1" || host_ip == "[::1]" ||
           host_ip == "localhost" || host_ip.rfind("127.", 0) == 0;
}

// Determine whether two endpoints reside on the same physical host.
// Prefers kernel boot_id so processes in separate containers/pods on the same
// host (different Pod IPs and /etc/machine-id) still match. Falls back to host
// IP comparison for peers that do not publish boot_id, and conservatively
// returns true when neither host identity signal is available.
inline bool IsSamePhysicalHost(const std::string& local_boot_id,
                               const std::string& remote_boot_id,
                               const std::string& local_host_ip,
                               const std::string& remote_host_ip) {
    if (!local_boot_id.empty() && !remote_boot_id.empty()) {
        return local_boot_id == remote_boot_id;
    }
    if (IsLoopbackHostIp(local_host_ip) || IsLoopbackHostIp(remote_host_ip)) {
        return true;
    }
    if (!local_host_ip.empty() && !remote_host_ip.empty()) {
        return local_host_ip == remote_host_ip;
    }
    return true;
}

// Mirrors hixl GetSocTypeByName(), which classifies any SoC whose name
// contains "Ascend950" as V5 (A5). Not static-cached so unit tests can vary
// the mocked SoC name across cases; transport init queries it once.
inline bool IsAscendA5Soc() {
    const char* soc_name = aclrtGetSocName();
    if (soc_name == nullptr || soc_name[0] == '\0') {
        return false;
    }
    return std::strstr(soc_name, "Ascend950") != nullptr;
}

// Select a same-NUMA neighbor partner index for `index` within `count` engines:
// - even count: index ^ 1 (e.g. 0<->1, 2<->3, 4<->5, 6<->7)
// - odd count:  (index + 1) % count
inline size_t PartnerEngineIndex(size_t index, size_t count) {
    if (count <= 1) {
        return index;
    }
    return (count % 2 == 0) ? (index ^ size_t{1}) : ((index + 1) % count);
}

// Pair a segment's primary engine with a same-NUMA neighbor partner engine so
// remote peers on the same physical card can route to the partner without
// crossing CPU sockets:
// - even engine_count: {primary, primary ^ 1} (e.g. 0<->1, 2<->3, 4<->5, 6<->7)
// - odd engine_count:  {primary, (primary + 1) % engine_count}
inline std::vector<size_t> DualEngineIndices(size_t primary_engine,
                                             size_t engine_count) {
    if (engine_count == 0 || primary_engine >= engine_count) {
        return {};
    }
    if (engine_count == 1) {
        return {primary_engine};
    }
    return {primary_engine, PartnerEngineIndex(primary_engine, engine_count)};
}

// Map a physical device id across endpoints in reverse modulo order:
// index = S - 1 - (physical_device_id % S).
// Unlike formulas scaled by ACL's visible device count, this does not collapse
// to the last endpoint when a client process sees only one masked device via
// ASCEND_RT_VISIBLE_DEVICES.
inline std::optional<uint32_t> ReverseDeviceIndex(uint32_t physical_device_id,
                                                  uint32_t endpoint_count) {
    if (endpoint_count == 0) {
        return std::nullopt;
    }
    return endpoint_count - 1 - (physical_device_id % endpoint_count);
}

// Select one remote endpoint index from `candidates`.
// - When `same_host` is true (intra-host, including across containers on the
//   same physical machine): avoid candidates whose physical device id matches
//   `local_physical_id` to prevent same-card multi-process contention.
//   - `prefer_primary == true` (dual-engine [primary, partner]): scan from
//     index 0 so non-same-card peers stay on the NUMA-local primary engine and
//     only same-card peers fall back to the partner.
//   - `prefer_primary == false` (pairwise all-engine): use the same neighbor
//     pairing as dual-engine — locate the matching physical card position (or
//     `local_physical_id % count` when absent) and select its partner via
//     PartnerEngineIndex (e.g. 0<->1, 2<->3, 4<->5, 6<->7), skipping any
//     same-card candidate.
// - When `same_host` is false (cross-host): deliberately prefer a candidate
//   whose physical device id matches `local_physical_id` (same-plane /
//   same-rail routing across hosts). If none matches, fall back to index 0
//   when `prefer_primary` is true (NUMA-local primary) or
//   `local_physical_id % count` otherwise.
// When `candidate_physical_id(endpoint_idx)` returns < 0, the endpoint index
// itself is used as the fallback card id.
template <typename CandidateList, typename PhysicalIdLookup>
inline std::optional<size_t> SelectRemoteCandidateIndex(
    const CandidateList& candidates, uint32_t local_physical_id,
    PhysicalIdLookup&& candidate_physical_id, bool prefer_primary = false,
    bool same_host = true) {
    if (candidates.empty()) {
        return std::nullopt;
    }
    const size_t count = candidates.size();
    if (count == 1) {
        return *candidates.begin();
    }
    const int32_t local_phy = static_cast<int32_t>(local_physical_id);
    auto effective_remote_id_at = [&](size_t pos) -> int32_t {
        const size_t endpoint_idx = *std::next(candidates.begin(), pos);
        const int32_t remote_phy = candidate_physical_id(endpoint_idx);
        return remote_phy >= 0 ? remote_phy
                               : static_cast<int32_t>(endpoint_idx);
    };
    std::optional<size_t> same_pos;
    for (size_t pos = 0; pos < count; ++pos) {
        if (effective_remote_id_at(pos) == local_phy) {
            same_pos = pos;
            break;
        }
    }
    if (!same_host) {
        if (same_pos.has_value()) {
            return *std::next(candidates.begin(), *same_pos);
        }
        if (prefer_primary) {
            return *candidates.begin();
        }
        return *std::next(candidates.begin(),
                          static_cast<size_t>(local_physical_id) % count);
    }
    size_t start = 0;
    if (!prefer_primary) {
        const size_t base_pos =
            same_pos.has_value()
                ? *same_pos
                : (static_cast<size_t>(local_physical_id) % count);
        start = PartnerEngineIndex(base_pos, count);
    }
    for (size_t offset = 0; offset < count; ++offset) {
        const size_t pos = (start + offset) % count;
        if (effective_remote_id_at(pos) != local_phy) {
            return *std::next(candidates.begin(), pos);
        }
    }
    return *std::next(candidates.begin(), start);
}

}  // namespace mooncake

#endif  // ASCEND_DEVICE_INDEX_H_
