#pragma once

// Write-time media placement for the flat allocation strategy
// (--allocation_strategy=flat). KV blocks are write-once, so the medium is
// chosen once at PutStart from optional hints the inference engine knows at
// write time, and the block is never migrated afterwards.
//
// This header holds the wire types carried in ReplicateConfig and the pure
// placement decision, so the decision can be tested without a master.

#include <cstdint>
#include <optional>
#include <ostream>
#include <string_view>

namespace mooncake {

// Requested medium for one key. AUTO applies the configured policy.
enum class FlatTargetMedia : uint8_t {
    AUTO = 0,
    PREFER_DRAM = 1,
    PREFER_SSD = 2,
};

inline constexpr bool IsKnownFlatTargetMedia(FlatTargetMedia media) noexcept {
    switch (media) {
        case FlatTargetMedia::AUTO:
        case FlatTargetMedia::PREFER_DRAM:
        case FlatTargetMedia::PREFER_SSD:
            return true;
    }
    return false;
}

// Write-time hints for one key. Every field is optional in effect: zero
// means "unknown", and a hint with all fields zero behaves like no hint.
struct FlatWriteHint {
    FlatTargetMedia target_media{FlatTargetMedia::AUTO};
    // Radix-tree reference count of the prefix this block belongs to.
    uint32_t prefix_refcount{0};
    // Tokens newly written (not served from cache) in this turn.
    uint64_t uncached_tokens{0};
    // Accumulated context length of the session after this turn.
    uint64_t session_context_tokens{0};

    bool operator==(const FlatWriteHint&) const = default;

    bool HasSignal() const noexcept {
        return target_media != FlatTargetMedia::AUTO || prefix_refcount != 0 ||
               uncached_tokens != 0 || session_context_tokens != 0;
    }
};

inline std::ostream& operator<<(std::ostream& os, FlatTargetMedia media) {
    switch (media) {
        case FlatTargetMedia::AUTO:
            return os << "AUTO";
        case FlatTargetMedia::PREFER_DRAM:
            return os << "PREFER_DRAM";
        case FlatTargetMedia::PREFER_SSD:
            return os << "PREFER_SSD";
    }
    return os << "UNKNOWN";
}

inline std::ostream& operator<<(std::ostream& os, const FlatWriteHint& hint) {
    return os << "{target_media: " << hint.target_media
              << ", prefix_refcount: " << hint.prefix_refcount
              << ", uncached_tokens: " << hint.uncached_tokens
              << ", session_context_tokens: " << hint.session_context_tokens
              << "}";
}

// --flat_placement_policy.
enum class FlatPlacementPolicy : uint8_t {
    // Choose DRAM or SSD from the write hints and DRAM pressure; without a
    // hint, behave like LATENCY_FIRST.
    HEURISTIC = 0,
    // DRAM first; SSD only on an explicit PREFER_SSD hint.
    LATENCY_FIRST = 1,
    // SSD first; DRAM only on an explicit PREFER_DRAM hint.
    CAPACITY_FIRST = 2,
};

inline std::optional<FlatPlacementPolicy> ParseFlatPlacementPolicy(
    std::string_view name) {
    if (name == "heuristic") return FlatPlacementPolicy::HEURISTIC;
    if (name == "latency_first") return FlatPlacementPolicy::LATENCY_FIRST;
    if (name == "capacity_first") return FlatPlacementPolicy::CAPACITY_FIRST;
    return std::nullopt;
}

inline std::string_view FlatPlacementPolicyName(
    FlatPlacementPolicy policy) noexcept {
    switch (policy) {
        case FlatPlacementPolicy::HEURISTIC:
            return "heuristic";
        case FlatPlacementPolicy::LATENCY_FIRST:
            return "latency_first";
        case FlatPlacementPolicy::CAPACITY_FIRST:
            return "capacity_first";
    }
    return "heuristic";
}

inline constexpr uint64_t kDefaultFlatShortWriteThresholdTokens = 8192;
inline constexpr uint64_t kDefaultFlatAgentContextThresholdTokens = 65536;

struct FlatPlacementConfig {
    FlatPlacementPolicy policy{FlatPlacementPolicy::HEURISTIC};
    // τ: writes with fewer uncached tokens stay in DRAM (heuristic rule 5).
    uint64_t short_write_threshold_tokens{
        kDefaultFlatShortWriteThresholdTokens};
    // L_agent: sessions at or above this context go to SSD (rule 3).
    uint64_t agent_context_threshold_tokens{
        kDefaultFlatAgentContextThresholdTokens};
    // When the chosen medium cannot take the write, place it on the other
    // medium instead of failing the PutStart.
    bool fallback_on_full{true};
};

enum class FlatMedia : uint8_t {
    DRAM = 0,
    SSD = 1,
};

// Why a medium was chosen; for logs and tests.
enum class FlatPlacementReason : uint8_t {
    EXPLICIT = 0,       // target_media named a medium
    DRAM_PRESSURE = 1,  // DRAM above the eviction high watermark
    LONG_SESSION = 2,   // session_context_tokens >= L_agent
    SHARED_PREFIX = 3,  // prefix_refcount > 1
    SHORT_WRITE = 4,    // uncached_tokens < τ
    LONG_WRITE = 5,     // uncached_tokens >= τ
    NO_HINT = 6,        // heuristic without a usable hint
    POLICY = 7,         // latency_first / capacity_first default
};

struct FlatPlacementDecision {
    FlatMedia media{FlatMedia::DRAM};
    FlatPlacementReason reason{FlatPlacementReason::NO_HINT};

    bool operator==(const FlatPlacementDecision&) const = default;
};

// Chooses the medium for one write. An explicit target_media always wins;
// otherwise the policy applies. For HEURISTIC the rules are, in order:
// DRAM pressure, long session, shared prefix, short write, long write.
inline FlatPlacementDecision DecideFlatPlacement(
    const FlatPlacementConfig& config, const std::optional<FlatWriteHint>& hint,
    bool dram_above_high_watermark) {
    if (hint && hint->target_media == FlatTargetMedia::PREFER_DRAM) {
        return {FlatMedia::DRAM, FlatPlacementReason::EXPLICIT};
    }
    if (hint && hint->target_media == FlatTargetMedia::PREFER_SSD) {
        return {FlatMedia::SSD, FlatPlacementReason::EXPLICIT};
    }
    switch (config.policy) {
        case FlatPlacementPolicy::LATENCY_FIRST:
            return {FlatMedia::DRAM, FlatPlacementReason::POLICY};
        case FlatPlacementPolicy::CAPACITY_FIRST:
            return {FlatMedia::SSD, FlatPlacementReason::POLICY};
        case FlatPlacementPolicy::HEURISTIC:
            break;
    }
    if (!hint || !hint->HasSignal()) {
        return {FlatMedia::DRAM, FlatPlacementReason::NO_HINT};
    }
    if (dram_above_high_watermark) {
        return {FlatMedia::SSD, FlatPlacementReason::DRAM_PRESSURE};
    }
    if (hint->session_context_tokens >= config.agent_context_threshold_tokens) {
        return {FlatMedia::SSD, FlatPlacementReason::LONG_SESSION};
    }
    if (hint->prefix_refcount > 1) {
        return {FlatMedia::DRAM, FlatPlacementReason::SHARED_PREFIX};
    }
    if (hint->uncached_tokens < config.short_write_threshold_tokens) {
        return {FlatMedia::DRAM, FlatPlacementReason::SHORT_WRITE};
    }
    return {FlatMedia::SSD, FlatPlacementReason::LONG_WRITE};
}

}  // namespace mooncake
