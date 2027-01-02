#pragma once

#include <cstdint>
#include <map>

namespace mooncake {

// Mount generations are unique across the primary, including chunks sharing
// an endpoint. A higher generation alone does not retire a lower one.
struct SegmentGenerationHistory {
    uint64_t max_generation{0};
    // Closed intervals of explicitly unmounted generations. Coalescing keeps
    // churn on one endpoint from growing the snapshot by one row per mount.
    std::map<uint64_t, uint64_t> retired;

    bool IsRetired(uint64_t generation) const;
    void Retire(uint64_t generation);
};

}  // namespace mooncake
