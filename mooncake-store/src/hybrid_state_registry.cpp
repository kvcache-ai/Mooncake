#include "hybrid_state_registry.h"

#include <algorithm>
#include <functional>
#include <mutex>

namespace mooncake {

tl::expected<void, ErrorCode> HybridStateRegistry::RegisterLayout(
    const StateLayout& layout) {
    const auto& offsets = layout.layer_offsets;
    if (layout.schema_id.empty() || layout.alignment_tokens == 0 ||
        layout.window_tokens == 0 || offsets.empty() ||
        offsets.back() >= layout.slot_bytes ||
        std::adjacent_find(offsets.begin(), offsets.end(),
                           std::greater_equal<>()) != offsets.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::unique_lock lock(mutex_);
    const auto [it, inserted] = layouts_.try_emplace(layout.schema_id, layout);
    if (!inserted && it->second != layout) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> HybridStateRegistry::Put(
    const StateKey& key, uint64_t payload_bytes,
    std::optional<Clock::duration> ttl) {
    std::unique_lock lock(mutex_);
    const auto layout = layouts_.find(key.schema_id);
    if (layout == layouts_.end() || key.prefix_content_hash.empty() ||
        key.aligned_length == 0 ||
        key.aligned_length % layout->second.alignment_tokens != 0 ||
        payload_bytes != layout->second.slot_bytes) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto now = Clock::now();
    if (ttl && (*ttl < Clock::duration::zero() ||
                Clock::time_point::max() - *ttl < now)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto& deadlines = entries_.get<1>();
    deadlines.erase(deadlines.begin(), deadlines.upper_bound(now));
    if (ttl == Clock::duration::zero()) {
        entries_.erase(key);
        return {};
    }
    const auto deadline = ttl ? now + *ttl : Clock::time_point::max();
    const auto [it, inserted] = entries_.insert(Entry{key, deadline});
    if (!inserted) {
        entries_.modify(it, [deadline](Entry& e) { e.expires_at = deadline; });
    }
    return {};
}

tl::expected<StateProbe, ErrorCode> HybridStateRegistry::Probe(
    const StateKey& key) const {
    std::shared_lock lock(mutex_);
    const auto layout = layouts_.find(key.schema_id);
    if (layout == layouts_.end() || key.prefix_content_hash.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto it = entries_.find(key);
    return StateProbe{it != entries_.end() && Clock::now() < it->expires_at,
                      layout->second.window_tokens};
}

bool HybridStateRegistry::Evict(const StateKey& key) {
    std::unique_lock lock(mutex_);
    return entries_.erase(key) != 0;
}

}  // namespace mooncake
