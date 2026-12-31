#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "hybrid_state_registry.h"

namespace mooncake {

class MasterService;

struct HybridStateQuery {
    const HybridStateRegistry& registry;
    std::string schema_id;
    // One chain hash per candidate block, in the same order as the probes.
    // The hash of the last contiguous hit may differ from the request tail.
    std::span<const std::string> prefix_hashes;
};

struct HybridHit {
    uint64_t block_hit_length = 0;
    uint64_t usable_hit_length = 0;
    bool state_hit = false;
    uint64_t step_back_blocks = 0;
    // Logical replay window, capped by the available prefix. The difference
    // between the two hit lengths includes any extra block rounding.
    uint64_t recompute_window_tokens = 0;
};

// Consumes BatchProbeKey results. Passing state opts into bounded replay and
// is appropriate only for engines that support replaying this layout's window.
// Without it, only the contiguous block run is examined.
[[nodiscard]] tl::expected<HybridHit, ErrorCode> ResolveHybridHit(
    std::span<const tl::expected<bool, ErrorCode>> block_hits,
    uint64_t block_size, const HybridStateQuery* state = nullptr);

// In-process Master convenience path. Neither probe grants a read lease.
[[nodiscard]] tl::expected<HybridHit, ErrorCode> ProbeHybridHit(
    MasterService& master, const std::vector<std::string>& block_keys,
    uint64_t block_size, const HybridStateQuery& state);

}  // namespace mooncake
