#pragma once

#include <cstdint>
#include <optional>

namespace mooncake {

struct TransferSubmitterConfig {
    // Unset leaves transport-dependent automatic selection to the submitter.
    std::optional<bool> memcpy_enabled_override;

    // Per memory endpoint within one BatchGet. Zero disables the limit.
    uint64_t batch_get_inflight_bytes = uint64_t{2} << 30;

    static TransferSubmitterConfig FromEnvironment();
};

}  // namespace mooncake
