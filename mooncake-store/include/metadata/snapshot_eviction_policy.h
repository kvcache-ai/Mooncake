#pragma once

// Decides which states of prefix snapshots go first. It knows the tree only
// from the changes it is told, and touches no object: the caller ranks the
// states.
//
// The rule: a snapshot is superseded while it has exactly one child, as the
// chain has moved on. With a second child it is a fork point, which requests
// come back to. A state goes first once all snapshots that have it are
// superseded.
//
// Its lock is a leaf, so both calls are safe under any other lock.

#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "common/incremental_node_map.h"
#include "common/transparent_string_hash.h"
#include "metadata/prefix_snapshot_change.h"

namespace mooncake {
namespace metadata {

class SnapshotEvictionPolicy {
   public:
    // Takes in changes of the tree. It has to be told every one, once, in any
    // order. Only states of these snapshots may get a new answer below.
    void Apply(const std::vector<PrefixSnapshotChange>& changes);

    // True as well for a state that no snapshot in the tree has. Ask after
    // Apply(), under the lock that guards the rank you set: then the last of
    // several racing callers sets the right one.
    [[nodiscard]] bool EvictFirst(std::string_view state_key) const;

   private:
    mutable std::mutex lock_;
    // How many snapshots that are not superseded have each state. Negative for
    // a moment if racing changes arrive out of order.
    IncrementalNodeMap<std::string, int32_t, TransparentStringHash> counts_;
};

}  // namespace metadata
}  // namespace mooncake
