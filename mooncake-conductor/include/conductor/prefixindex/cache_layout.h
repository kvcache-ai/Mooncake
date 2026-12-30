#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "conductor/common/types.h"
#include "conductor/prefixindex/hash_strategy.h"

namespace mooncake::conductor::prefixindex {

constexpr int64_t kMaxBlockTokens = 1048576;
constexpr int64_t kMaxAlignmentTokens = 1 << 24;

enum class MatchPolicy { kDense, kCheckpoint, kWindow };
enum class LayoutSource { kVllm, kSglang, kMooncake };

struct CacheGroupLayout {
    std::string id;
    MatchPolicy match = MatchPolicy::kDense;
    int64_t block_tokens = 0;
    int64_t window_tokens = 0;
    // Exact retained Store-page tail from a verified L3 layout; zero uses
    // the native sliding-attention window formula.
    int64_t trailing_blocks = 0;
    int64_t alignment_tokens = 0;
    bool required = true;
    // False for provisional slots created by early Store events before the
    // engine confirms the group's recovery policy.
    bool policy_confirmed = true;
    std::vector<std::string> parts{"default"};
    std::string event_kind;

    bool operator==(const CacheGroupLayout&) const = default;
};

// Immutable geometry snapshot shared by HybridIndex and Query callers.
// Token counts refer to logical KV positions.
struct CacheLayout {
    std::string id;
    int64_t hash_unit_tokens = 0;
    int64_t alignment_tokens = 0;
    // Primary logical-prefix capacity limit; 0 disables logical eviction.
    size_t max_blocks = 200000;
    // Secondary safety cap on physical part records; 0 disables record cap.
    size_t max_records = 200000;
    // Set true for dynamically discovered vLLM layouts so mid-stream
    // checkpoint-only arrival stays fail-closed until a dense group confirms.
    bool require_dense_group = false;
    std::vector<HashDomain> hash_domains{HashDomain::kRaw};
    std::optional<std::string> sglang_extra_key;
    std::vector<CacheGroupLayout> groups;
    // Nonempty when existing producer metadata cannot certify the deployment's
    // complete recovery layout. Such contexts return zero hits, never ordinary
    // Full-attention hits inferred from a subset of the required components.
    std::string unavailable_reason;

    bool HasUnconfirmedGroups() const;
    bool HasConfirmedDenseGroup() const;
    bool CanServeQueries() const;

    bool operator==(const CacheLayout&) const = default;
};

struct ObjectPartRule {
    std::string key_prefix;
    std::string key_suffix;
    size_t group = 0;
    size_t part = 0;
    std::string replica = "default";
    bool operator==(const ObjectPartRule&) const = default;
};

// Internal binding derived from dynamic discovery or engine HTTP metadata.
// Never serialized in ServiceConfig or client RPCs.
struct SourceLayout {
    std::shared_ptr<const CacheLayout> layout;
    LayoutSource source = LayoutSource::kVllm;
    std::map<int64_t, size_t> groups;
    std::vector<ObjectPartRule> objects;
    std::string storage_domain;
    std::set<std::string> readable_domains;
    HashDomain hash_domain = HashDomain::kRaw;
    bool dynamic_groups_allowed = false;
};

// Overflow-safe LCM bounded by kMaxAlignmentTokens; returns nullopt on
// non-positive inputs or overflow.
std::optional<int64_t> CheckedLcm(int64_t a, int64_t b);

// Trailing blocks native vLLM retains for a sliding window of window_tokens
// split into blocks of block_tokens.
int64_t RequiredWindowTrailingBlocks(int64_t window_tokens,
                                     int64_t block_tokens);
std::string ValidateCacheLayout(const CacheLayout& layout);
std::string ValidateLayoutProfile(const CacheLayout& layout,
                                  const common::ResolvedHashProfile& profile);

}  // namespace mooncake::conductor::prefixindex
