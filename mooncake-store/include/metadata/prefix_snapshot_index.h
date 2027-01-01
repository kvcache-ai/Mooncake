#pragma once

// The tree of prefix snapshots of one namespace. It only knows names: the
// caller finds out which objects are still readable, and the changes it reports
// have no meaning here. Its lock is a leaf.

#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/incremental_node_map.h"
#include "common/transparent_string_hash.h"
#include "metadata/prefix_snapshot_change.h"
#include "rpc_types.h"

namespace mooncake {
namespace metadata {

class PrefixSnapshotIndex {
   public:
    struct Update {
        std::vector<PrefixSnapshotChange> changes;
        // For the caller to check, and to erase if objects of them are gone.
        // Over many commits every leaf has its turn.
        std::vector<PrefixSnapshotRef> leaves;
    };
    // A known id keeps its parent and `keys` and takes the new states:
    // the old snapshot goes and a new one comes. Null if the parent is unknown.
    [[nodiscard]] std::optional<Update> Commit(PrefixSnapshot snapshot);

    // The known ones of `ids` (see MasterService::MatchPrefixSnapshot), deepest
    // first, each with its place there.
    [[nodiscard]] std::vector<std::pair<PrefixSnapshotRef, size_t>> Known(
        std::string_view ids, size_t id_size) const;

    // The snapshots from the root to `id`; empty if it is unknown.
    [[nodiscard]] std::vector<PrefixSnapshotRef> Chain(
        std::string_view id) const;

    // Drops `leaf` unless it is gone, was committed again or has a child.
    [[nodiscard]] std::vector<PrefixSnapshotChange> EraseLeaf(
        const PrefixSnapshotRef& leaf);

   private:
    struct Node {
        PrefixSnapshotRef snapshot;
        Node* parent = nullptr;
        uint32_t children = 0;
        std::list<Node*>::iterator walk;
    };

    const Node* Find(std::string_view id) const;

    // Passed by readers and kept by writers, which readers that overlap could
    // otherwise keep from lock_ for ever.
    mutable std::mutex turn_;
    mutable std::shared_mutex lock_;
    // Rehashes in steps, not in one pause, and keeps nodes in place.
    IncrementalNodeMap<std::string, Node, TransparentStringHash> nodes_;
    std::list<Node*> walk_;
};

}  // namespace metadata
}  // namespace mooncake
