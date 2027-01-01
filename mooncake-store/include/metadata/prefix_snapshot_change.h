#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include "rpc_types.h"

namespace mooncake {
namespace metadata {

// The tree hands out the same pointer for an id until the id is committed
// again.
using PrefixSnapshotRef = std::shared_ptr<const PrefixSnapshot>;

// How many children a snapshot had and has in the tree. Null: it is not in the
// tree.
struct PrefixSnapshotChange {
    PrefixSnapshotRef snapshot;
    std::optional<uint32_t> before;
    std::optional<uint32_t> after;
};

}  // namespace metadata
}  // namespace mooncake
