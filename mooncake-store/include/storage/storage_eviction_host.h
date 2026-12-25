#pragma once

#include <chrono>
#include <cstdint>
#include <functional>

#include "metadata/object_route.h"

namespace mooncake {
class DeferredRelease;

namespace metadata {
class Namespace;
class NamespaceTable;
class ObjectView;
}  // namespace metadata

namespace eviction {
class EvictionPolicy;
}  // namespace eviction

// Read-lock-safe eviction verdict for filesystem DFS candidates.
enum class DfsEvictionDecision : uint8_t {
    kAccept,
    kDefer,
    kReject,
};

// Host contract injected into storage tier managers so they can validate and
// reclaim metadata without depending back on MasterService.
//
// Lifetime: all referenced host objects (`namespaces`, `policy`, and any state
// captured by callbacks) must remain alive until the owning manager's Stop() /
// Reset() completes.
struct StorageEvictionHost {
    metadata::NamespaceTable* namespaces{nullptr};
    const eviction::EvictionPolicy* policy{nullptr};
    std::function<DfsEvictionDecision(const metadata::ObjectView&,
                                      std::chrono::system_clock::time_point,
                                      bool fallback)>
        decide_dfs;
    std::function<void(metadata::Namespace&, const route::WriteGuard&,
                       DeferredRelease&)>
        tear_down;
    // Lock-free admission probe consulted before remote capacity I/O.
    std::function<bool()> admits_workers;
    // Runs `fn` under the service's shared state lock when business workers are
    // admitted; returns false and skips `fn` otherwise.
    std::function<bool(const std::function<void()>&)> with_state_read_lock;

    [[nodiscard]] bool Valid() const noexcept {
        return namespaces != nullptr && admits_workers && with_state_read_lock;
    }
};

}  // namespace mooncake
