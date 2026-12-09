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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <optional>
#include <vector>

namespace mooncake {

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
    const size_t partner = (engine_count % 2 == 0)
                               ? (primary_engine ^ size_t{1})
                               : ((primary_engine + 1) % engine_count);
    return {primary_engine, partner};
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

// Select one remote endpoint index from `candidates`, skipping any candidate
// whose physical device id matches `local_physical_id` (avoiding same-card
// multi-process transfers).
// - When `prefer_primary` is true (dual-engine registration preserving
//   [primary, partner] order), scan from index 0 so non-same-card peers stay on
//   the NUMA-local primary engine and only same-card peers fall back to the
//   partner; across N segments this balances every server engine evenly.
// - Otherwise (pairwise all-engine registration), start from
//   ReverseDeviceIndex(local_physical_id, count) for balanced routing.
// When `candidate_physical_id(endpoint_idx)` returns < 0, the endpoint index
// itself is used as the fallback card id.
template <typename CandidateList, typename PhysicalIdLookup>
inline std::optional<size_t> SelectRemoteCandidateIndex(
    const CandidateList& candidates, uint32_t local_physical_id,
    PhysicalIdLookup&& candidate_physical_id, bool prefer_primary = false) {
    if (candidates.empty()) {
        return std::nullopt;
    }
    const size_t count = candidates.size();
    if (count == 1) {
        return *candidates.begin();
    }
    size_t start = 0;
    if (!prefer_primary) {
        const auto base =
            ReverseDeviceIndex(local_physical_id, static_cast<uint32_t>(count));
        if (!base) {
            return std::nullopt;
        }
        start = *base;
    }
    const int32_t local_phy = static_cast<int32_t>(local_physical_id);
    for (size_t offset = 0; offset < count; ++offset) {
        const size_t pos = (start + offset) % count;
        const size_t endpoint_idx = *std::next(candidates.begin(), pos);
        const int32_t remote_phy = candidate_physical_id(endpoint_idx);
        const int32_t effective_remote_id =
            remote_phy >= 0 ? remote_phy : static_cast<int32_t>(endpoint_idx);
        if (effective_remote_id != local_phy) {
            return endpoint_idx;
        }
    }
    return *std::next(candidates.begin(), start);
}

}  // namespace mooncake

#endif  // ASCEND_DEVICE_INDEX_H_
