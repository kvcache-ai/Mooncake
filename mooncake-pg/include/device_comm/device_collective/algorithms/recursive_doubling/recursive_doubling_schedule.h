#pragma once

#include <cstdint>

#include "common_types.h"

namespace mooncake {

struct RecursiveDoublingRound {
    uint32_t receive_peer;
    uint32_t send_peer;
    uint32_t blocks;
};

// After exchanging span blocks, each rank holds up to 2 * span
// consecutive contributions in cyclic active-index order.
MOONCAKE_PG_HOST_DEVICE constexpr RecursiveDoublingRound recursiveDoublingRound(
    uint32_t self, uint32_t count, uint32_t span) {
    return {(self + span) % count, (self + count - span) % count,
            span < count - span ? span : count - span};
}

}  // namespace mooncake
