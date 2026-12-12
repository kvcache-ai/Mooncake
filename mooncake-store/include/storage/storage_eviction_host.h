#pragma once

#include <functional>

#include "eviction/policy.h"
#include "metadata/namespace_table.h"

namespace mooncake {

// Host contract injected into storage tier managers so they can validate and
// reclaim metadata without depending back on MasterService.
struct StorageEvictionHost {
    metadata::NamespaceTable* namespaces{nullptr};
    const eviction::EvictionPolicy* policy{nullptr};
    std::function<void(metadata::Namespace&, const route::WriteGuard&)>
        tear_down;
    // Runs `fn` under the service's shared state lock when business workers are
    // admitted; returns false and skips `fn` otherwise.
    std::function<bool(const std::function<void()>&)> with_state_read_lock;

    [[nodiscard]] bool Valid() const noexcept {
        return namespaces != nullptr && policy != nullptr && tear_down &&
               with_state_read_lock;
    }
};

}  // namespace mooncake
