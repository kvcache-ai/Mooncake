#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "metrics/primitives.h"

namespace mooncake {

MC_DECLARE_GAUGE(master_key_count);
MC_DECLARE_GAUGE(master_soft_pin_key_count);
MC_DECLARE_HISTOGRAM(master_value_size_distribution);
MC_DECLARE_FAMILY(master_key_count_by_group, ::mooncake::store::metrics::Gauge);
MC_DECLARE_FAMILY(master_value_bytes_by_group,
                  ::mooncake::store::metrics::Gauge);

inline constexpr size_t kMaxKeyGroups = 32;
inline constexpr size_t kKeyGroupHandleSlots = kMaxKeyGroups + 1;
inline constexpr uint8_t kUnassignedKeyGroup = 0xFF;

struct KeyGroupFastState {
    std::atomic<bool> enabled{false};
    // Pre-bound pointer-stable handles from master_key_count_by_group and
    // master_value_bytes_by_group; updated only during ConfigureKeyGroups.
    std::array<store::metrics::Gauge*, kKeyGroupHandleSlots> count_handles{};
    std::array<store::metrics::Gauge*, kKeyGroupHandleSlots> bytes_handles{};
};

extern KeyGroupFastState g_key_group_fast_state;

// Startup-only configuration: must not run concurrently with ObjectMetadata
// construction or destruction.
void ConfigureKeyGroups(const std::string& spec);
uint8_t ClassifyKeyGroupSlow(std::string_view key) noexcept;

inline uint8_t ClassifyKeyGroupFast(std::string_view key) noexcept {
    if (!g_key_group_fast_state.enabled.load(std::memory_order_acquire))
        [[likely]] {
        return kUnassignedKeyGroup;
    }
    return ClassifyKeyGroupSlow(key);
}

inline void IncKeyGroupFast(uint8_t group, int64_t value_bytes) noexcept {
    if (!g_key_group_fast_state.enabled.load(std::memory_order_acquire) ||
        group >= kKeyGroupHandleSlots) [[likely]] {
        return;
    }
    if (auto* count_gauge = g_key_group_fast_state.count_handles[group]) {
        count_gauge->Increment(1);
    }
    if (auto* bytes_gauge = g_key_group_fast_state.bytes_handles[group]) {
        bytes_gauge->Increment(value_bytes);
    }
}

inline void DecKeyGroupFast(uint8_t group, int64_t value_bytes) noexcept {
    if (!g_key_group_fast_state.enabled.load(std::memory_order_acquire) ||
        group >= kKeyGroupHandleSlots) [[likely]] {
        return;
    }
    if (auto* count_gauge = g_key_group_fast_state.count_handles[group]) {
        count_gauge->Decrement(1);
    }
    if (auto* bytes_gauge = g_key_group_fast_state.bytes_handles[group]) {
        bytes_gauge->Decrement(value_bytes);
    }
}

}  // namespace mooncake
