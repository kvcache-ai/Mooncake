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

#ifndef MOONCAKE_EP_TOPK_SHADOW_H
#define MOONCAKE_EP_TOPK_SHADOW_H

#include <cstddef>
#include <cstdint>
#include <string>

#include <mooncake_ep_dispatch_slots.h>

namespace mooncake {

inline constexpr int kTopkShadowMaxTokens = 1024;
inline constexpr int kTopkShadowMaxTopk = 32;
inline constexpr int kTopkShadowSlots = kEpDispatchSlots;
inline constexpr size_t kTopkShadowBytes =
    static_cast<size_t>(kTopkShadowMaxTokens) *
    static_cast<size_t>(kTopkShadowMaxTopk) * sizeof(int64_t);

inline bool validateTopkShadowShape(int num_tokens, int num_topk,
                                    size_t& out_copy_bytes,
                                    std::string* error_message = nullptr) {
    out_copy_bytes = 0;
    if (num_tokens >= 0 && num_tokens <= kTopkShadowMaxTokens && num_topk > 0 &&
        num_topk <= kTopkShadowMaxTopk) {
        const size_t bytes = static_cast<size_t>(num_tokens) *
                             static_cast<size_t>(num_topk) * sizeof(int64_t);
        if (bytes <= kTopkShadowBytes) {
            out_copy_bytes = bytes;
            return true;
        }
    }

    if (error_message != nullptr) {
        std::string bytes = "invalid";
        if (num_tokens >= 0 && num_topk >= 0) {
            const uint64_t elements =
                static_cast<uint64_t>(num_tokens) * num_topk;
            bytes = elements <= UINT64_MAX / sizeof(int64_t)
                        ? std::to_string(elements * sizeof(int64_t))
                        : "overflow";
        }
        *error_message =
            "topk_shadow shape out of bounds: num_tokens=" +
            std::to_string(num_tokens) +
            ", num_topk=" + std::to_string(num_topk) + ", bytes=" + bytes +
            "; limits: kTopkShadowMaxTokens=" +
            std::to_string(kTopkShadowMaxTokens) +
            ", kTopkShadowMaxTopk=" + std::to_string(kTopkShadowMaxTopk) +
            ", kTopkShadowBytes=" + std::to_string(kTopkShadowBytes);
    }
    return false;
}

inline bool computeTopkShadowOffset(int shadow_slot, int capacity_experts,
                                    size_t workspace_bytes,
                                    size_t& out_offset_bytes,
                                    std::string* error_message = nullptr) {
    constexpr size_t shadow_pool_bytes =
        static_cast<size_t>(kTopkShadowSlots) * kTopkShadowBytes;
    constexpr size_t counter_bytes_per_expert = 2 * sizeof(int);
    if (shadow_slot >= 0 && shadow_slot < kTopkShadowSlots &&
        capacity_experts > 0 && shadow_pool_bytes <= workspace_bytes &&
        static_cast<size_t>(capacity_experts) <=
            (workspace_bytes - shadow_pool_bytes) / counter_bytes_per_expert) {
        const size_t counter_bytes =
            static_cast<size_t>(capacity_experts) * counter_bytes_per_expert;
        out_offset_bytes =
            counter_bytes + static_cast<size_t>(shadow_slot) * kTopkShadowBytes;
        return true;
    }

    if (error_message != nullptr) {
        *error_message =
            "topk_shadow offset out of bounds: shadow_slot=" +
            std::to_string(shadow_slot) +
            ", capacity_experts=" + std::to_string(capacity_experts) +
            ", workspace_bytes=" + std::to_string(workspace_bytes) +
            "; kTopkShadowSlots=" + std::to_string(kTopkShadowSlots) +
            ", shadow_pool_bytes=" + std::to_string(shadow_pool_bytes);
    }
    return false;
}

}  // namespace mooncake

#endif  // MOONCAKE_EP_TOPK_SHADOW_H
