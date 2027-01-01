#include "conductor/prefixindex/cache_layout.h"

#include <algorithm>
#include <numeric>
#include <set>

namespace mooncake::conductor::prefixindex {

bool CacheLayout::HasUnconfirmedGroups() const {
    return std::any_of(groups.begin(), groups.end(), [](const auto& group) {
        return group.required && !group.policy_confirmed;
    });
}

bool CacheLayout::HasConfirmedDenseGroup() const {
    return std::any_of(groups.begin(), groups.end(), [](const auto& group) {
        return group.required && group.policy_confirmed &&
               group.match == MatchPolicy::kDense;
    });
}

bool CacheLayout::CanServeQueries() const {
    if (!unavailable_reason.empty() || groups.empty()) return false;
    if (HasUnconfirmedGroups()) return false;
    if (require_dense_group && !HasConfirmedDenseGroup()) return false;
    return std::any_of(groups.begin(), groups.end(),
                       [](const auto& group) { return group.required; });
}

std::optional<int64_t> CheckedLcm(int64_t a, int64_t b) {
    if (a <= 0 || b <= 0) return std::nullopt;
    const uint64_t ua = static_cast<uint64_t>(a);
    const uint64_t ub = static_cast<uint64_t>(b);
    const uint64_t g = std::gcd(ua, ub);
    const uint64_t scaled = ua / g;
    if (scaled > static_cast<uint64_t>(kMaxAlignmentTokens) / ub) {
        return std::nullopt;
    }
    return static_cast<int64_t>(scaled * ub);
}

int64_t RequiredWindowTrailingBlocks(int64_t window_tokens,
                                     int64_t block_tokens) {
    if (window_tokens <= 0 || block_tokens <= 0) return 0;
    const int64_t reachable = window_tokens - 1;
    const int64_t blocks =
        reachable / block_tokens + (reachable % block_tokens != 0);
    return std::max<int64_t>(1, blocks);
}

std::string ValidateCacheLayout(const CacheLayout& layout) {
    if (layout.id.empty() || layout.hash_unit_tokens <= 0 ||
        layout.alignment_tokens <= 0 ||
        layout.alignment_tokens % layout.hash_unit_tokens != 0 ||
        (layout.groups.empty() && layout.unavailable_reason.empty()))
        return "invalid cache layout geometry";
    if (layout.hash_domains.empty() ||
        std::set<HashDomain>(layout.hash_domains.begin(),
                             layout.hash_domains.end())
                .size() != layout.hash_domains.size())
        return "empty or duplicate hash domains";
    for (auto domain : layout.hash_domains) {
        if (domain != HashDomain::kRaw &&
            domain != HashDomain::kSglangStorage &&
            domain != HashDomain::kSglangEvent &&
            domain != HashDomain::kSglangDynamo)
            return "unsupported hash domain";
    }
    if (!layout.unavailable_reason.empty()) return "";
    std::set<std::string> ids;
    bool required = false;
    for (const auto& group : layout.groups) {
        if (group.id.empty() || !ids.insert(group.id).second)
            return "duplicate or empty group id";
        if (group.block_tokens <= 0 ||
            group.block_tokens % layout.hash_unit_tokens != 0 ||
            group.alignment_tokens <= 0 ||
            group.alignment_tokens % layout.hash_unit_tokens != 0)
            return "group geometry must align with the producer hash unit";
        if (group.window_tokens < 0 || group.trailing_blocks < 0 ||
            (group.match == MatchPolicy::kWindow) !=
                (group.window_tokens > 0 || group.trailing_blocks > 0))
            return "window groups require window_tokens or trailing_blocks";
        if (group.parts.empty()) return "group parts must not be empty";
        std::set<std::string> parts;
        for (const auto& part : group.parts) {
            if (part.empty() || !parts.insert(part).second)
                return "duplicate or empty part";
        }
        required = required || group.required;
    }
    return required ? "" : "layout has no required groups";
}

std::string ValidateLayoutProfile(const CacheLayout& layout,
                                  const common::ResolvedHashProfile& profile) {
    const bool sglang =
        profile.strategy == "sglang" || profile.strategy == "sglang_bigram";
    for (auto domain : layout.hash_domains) {
        if (sglang == (domain == HashDomain::kRaw))
            return "layout hash domains conflict with the registered hash "
                   "strategy";
    }
    return "";
}

}  // namespace mooncake::conductor::prefixindex
