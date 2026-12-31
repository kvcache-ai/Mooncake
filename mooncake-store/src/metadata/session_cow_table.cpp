#include "metadata/session_cow_table.h"

#include <array>
#include <bit>
#include <mutex>
#include <utility>

namespace mooncake::metadata {
namespace {

bool ValidSessionId(const SessionId& id) {
    return !id.empty() && id.size() <= 4096 &&
           id.find('\0') == std::string::npos;
}

}  // namespace

struct SessionCowTable::Node {
    uint64_t sample;  // Any index in this subtree.
    uint64_t bit;     // Highest differing bit, zero for leaves.
    std::array<Root, 2> children;
    BlockHandle block;
};

SessionCowTable::Root SessionCowTable::Bind(const Root& root,
                                            const BlockHandle& block) {
    const auto index = block->index;
    const auto split = root ? std::bit_floor(index ^ root->sample) : 0;
    if (!root || split > root->bit || root->bit == 0) {
        auto leaf = std::make_shared<Node>(Node{index, 0, {}, block});
        if (!root || split == 0) {
            return leaf;
        }
        // The new key diverges above the current branch. Keep the entire
        // previous subtree, including its leaves, behind the other edge.
        const bool side = (index & split) != 0;
        std::array<Root, 2> children;
        children[side] = std::move(leaf);
        children[!side] = root;
        return std::make_shared<Node>(
            Node{index, split, std::move(children), {}});
    }
    auto branch = std::make_shared<Node>(*root);
    auto& child = branch->children[(index & root->bit) != 0];
    child = Bind(child, block);
    return branch;
}

const SessionCowTable::BlockHandle* SessionCowTable::Find(const Root& root,
                                                          uint64_t index) {
    auto* node = root.get();
    // Branch bits strictly decrease, even after arbitrarily many clones.
    while (node->bit != 0) {
        node = node->children[(index & node->bit) != 0].get();
    }
    return node->sample == index ? &node->block : nullptr;
}

tl::expected<void, ErrorCode> SessionCowTable::Put(const SessionId& id,
                                                   uint64_t index,
                                                   route::ObjectRef object) {
    if (!ValidSessionId(id) || object.key.empty() || object.generation == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto block = std::make_shared<const Block>(Block{index, std::move(object)});
    std::unique_lock lock(mutex_);
    auto it = roots_.find(id);
    if (it == roots_.end()) {
        roots_.try_emplace(id, Bind({}, block));
    } else {
        it->second = Bind(it->second, block);
    }
    return {};
}

tl::expected<SessionCowTable::BlockHandle, ErrorCode> SessionCowTable::Get(
    const SessionId& id, uint64_t index) const {
    if (!ValidSessionId(id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_lock lock(mutex_);
    const auto it = roots_.find(id);
    if (it == roots_.end()) {
        return tl::make_unexpected(ErrorCode::SESSION_NOT_FOUND);
    }
    const auto* block = Find(it->second, index);
    if (!block) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    return *block;
}

tl::expected<void, ErrorCode> SessionCowTable::CloneSession(
    const SessionId& src, const SessionId& dst) {
    if (!ValidSessionId(src) || !ValidSessionId(dst) || src == dst) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::unique_lock lock(mutex_);
    const auto it = roots_.find(src);
    if (it == roots_.end()) {
        return tl::make_unexpected(ErrorCode::SESSION_NOT_FOUND);
    }
    if (!roots_.try_emplace(dst, it->second).second) {
        return tl::make_unexpected(ErrorCode::SESSION_ALREADY_EXISTS);
    }
    return {};
}

tl::expected<void, ErrorCode> SessionCowTable::DropSession(
    const SessionId& id) {
    if (!ValidSessionId(id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Releasing the last root may reclaim a whole tree. Do it after unlocking.
    Root retired;
    std::unique_lock lock(mutex_);
    const auto it = roots_.find(id);
    if (it == roots_.end()) {
        return tl::make_unexpected(ErrorCode::SESSION_NOT_FOUND);
    }
    retired = std::move(it->second);
    roots_.erase(id);
    return {};
}

size_t SessionCowTable::RefCount(const BlockHandle& block) const {
    if (!block) {
        return 0;
    }
    std::shared_lock lock(mutex_);
    size_t count = 0;
    for (const auto& [id, root] : roots_) {
        const auto* value = Find(root, block->index);
        if (value && *value == block) {
            ++count;
        }
    }
    return count;
}

}  // namespace mooncake::metadata
