#include "hybrid_hit_resolver.h"

#include <algorithm>
#include <limits>

#include "master_service.h"

namespace mooncake {

tl::expected<HybridHit, ErrorCode> ResolveHybridHit(
    std::span<const tl::expected<bool, ErrorCode>> block_hits,
    uint64_t block_size, const HybridStateQuery* state) {
    if (block_size == 0 ||
        (state && state->prefix_hashes.size() != block_hits.size())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    uint64_t blocks = 0;
    for (const auto& hit : block_hits) {
        if (!hit) return tl::make_unexpected(hit.error());
        if (!*hit) break;
        ++blocks;
    }
    if (blocks > std::numeric_limits<uint64_t>::max() / block_size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const uint64_t length = blocks * block_size;
    HybridHit result{length, length};
    if (!state || blocks == 0) return result;

    // Never round down the lookup: an earlier aligned slot cannot validate
    // an unaligned or longer tail, even if the two hashes happen to match.
    const auto probe = state->registry.Probe(
        {state->prefix_hashes[blocks - 1], length, state->schema_id});
    if (!probe) return tl::make_unexpected(probe.error());
    result.state_hit = probe->present;
    if (!result.state_hit) {
        const auto window = std::min(probe->window_tokens, length);
        result.recompute_window_tokens = window;
        result.step_back_blocks = 1 + (window - 1) / block_size;
        result.usable_hit_length -= result.step_back_blocks * block_size;
    }
    return result;
}

tl::expected<HybridHit, ErrorCode> ProbeHybridHit(
    MasterService& master, const std::vector<std::string>& block_keys,
    uint64_t block_size, const HybridStateQuery& state) {
    const auto hits =
        master.BatchProbeKey({}, block_keys, state.registry.tenant_id());
    return ResolveHybridHit(hits, block_size, &state);
}

}  // namespace mooncake
