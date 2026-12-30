#pragma once

#include <cstddef>
#include <optional>

namespace mooncake {

struct TransferSubmitterConfig {
    static constexpr size_t kDefaultBatchChunkSlices = 4096;

    // Unset leaves transport-dependent automatic selection to the submitter.
    std::optional<bool> memcpy_enabled_override;
    // Maximum number of slices grouped into a single submitted batch chunk.
    // 0 disables chunking and submits the whole endpoint/scatter group at once.
    size_t batch_chunk_slices = kDefaultBatchChunkSlices;

    static TransferSubmitterConfig FromEnvironment();
};

}  // namespace mooncake
