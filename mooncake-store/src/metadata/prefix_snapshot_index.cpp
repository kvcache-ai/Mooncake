#include "metadata/prefix_snapshot_index.h"

#include <algorithm>

namespace mooncake {
namespace metadata {

const PrefixSnapshotIndex::Node* PrefixSnapshotIndex::Find(
    std::string_view id) const {
    const auto it = nodes_.find(id);
    return it == nodes_.end() ? nullptr : &it->second;
}

std::optional<PrefixSnapshotIndex::Update> PrefixSnapshotIndex::Commit(
    PrefixSnapshot value) {
    Update result;
    auto& changes = result.changes;
    const std::lock_guard turn(turn_);
    const std::lock_guard lock(lock_);
    if (const auto it = nodes_.find(value.id); it != nodes_.end()) {
        Node& node = it->second;
        value.parent = node.snapshot->parent;
        value.keys = node.snapshot->keys;
        changes.push_back({node.snapshot, node.children, std::nullopt});
        node.snapshot =
            std::make_shared<const PrefixSnapshot>(std::move(value));
        changes.push_back({node.snapshot, std::nullopt, node.children});
    } else {
        Node* parent = nullptr;
        if (!value.parent.empty()) {
            const auto found = nodes_.find(value.parent);
            if (found == nodes_.end()) return std::nullopt;
            parent = &found->second;
        }
        Node& node = nodes_.try_emplace(value.id).first->second;
        node.snapshot =
            std::make_shared<const PrefixSnapshot>(std::move(value));
        node.parent = parent;
        node.walk = walk_.insert(walk_.end(), &node);
        changes.push_back({node.snapshot, std::nullopt, 0});
        if (parent) {
            const uint32_t before = parent->children++;
            changes.push_back({parent->snapshot, before, before + 1});
        }
    }
    // Two steps of an endless walk over all snapshots. A commit adds one, so
    // the walk keeps up.
    for (int i = 0; i < 2; ++i) {
        walk_.splice(walk_.end(), walk_, walk_.begin());
        const Node* const next = walk_.back();
        if (next->children == 0) result.leaves.push_back(next->snapshot);
    }
    return result;
}

std::vector<std::pair<PrefixSnapshotRef, size_t>> PrefixSnapshotIndex::Known(
    std::string_view ids, size_t id_size) const {
    std::vector<std::pair<PrefixSnapshotRef, size_t>> known;
    {
        const std::lock_guard turn(turn_);
    }
    const std::shared_lock lock(lock_);
    for (size_t i = ids.size() / id_size; i-- > 0;) {
        const Node* const node = Find(ids.substr(i * id_size, id_size));
        if (node) known.emplace_back(node->snapshot, i);
    }
    return known;
}

std::vector<PrefixSnapshotRef> PrefixSnapshotIndex::Chain(
    std::string_view id) const {
    std::vector<PrefixSnapshotRef> chain;
    {
        const std::lock_guard turn(turn_);
    }
    const std::shared_lock lock(lock_);
    for (const Node* node = Find(id); node; node = node->parent) {
        chain.push_back(node->snapshot);
    }
    std::reverse(chain.begin(), chain.end());
    return chain;
}

std::vector<PrefixSnapshotChange> PrefixSnapshotIndex::EraseLeaf(
    const PrefixSnapshotRef& leaf) {
    const std::lock_guard turn(turn_);
    const std::lock_guard lock(lock_);
    const auto it = nodes_.find(leaf->id);
    if (it == nodes_.end() || it->second.snapshot != leaf ||
        it->second.children != 0) {
        return {};
    }
    Node* const parent = it->second.parent;
    std::vector<PrefixSnapshotChange> changes{{leaf, 0, std::nullopt}};
    walk_.erase(it->second.walk);
    nodes_.erase(leaf->id);
    if (parent) {
        const uint32_t before = parent->children--;
        changes.push_back({parent->snapshot, before, before - 1});
    }
    return changes;
}

}  // namespace metadata
}  // namespace mooncake
