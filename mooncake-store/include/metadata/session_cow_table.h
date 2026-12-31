#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <shared_mutex>

#include <ylt/util/tl/expected.hpp>

#include "common/incremental_node_map.h"
#include "common/transparent_string_hash.h"
#include "metadata/object_route.h"
#include "types.h"

namespace mooncake::metadata {

// One tenant's runtime snapshots. Each root is an immutable compressed binary
// trie over logical block indices. The session map owns roots, branches own
// children and leaves own versioned object references. No parent session is
// needed to read a clone.
class SessionCowTable {
   public:
    struct Block {
        uint64_t index;
        route::ObjectRef object;
    };
    using BlockHandle = std::shared_ptr<const Block>;

    // First write creates the session. The caller resolves the publication
    // under the object route lock. A snapshot does not grant a read lease.
    [[nodiscard]] tl::expected<void, ErrorCode> Put(const SessionId& id,
                                                    uint64_t index,
                                                    route::ObjectRef object);
    [[nodiscard]] tl::expected<BlockHandle, ErrorCode> Get(
        const SessionId& id, uint64_t index) const;
    [[nodiscard]] tl::expected<void, ErrorCode> CloneSession(
        const SessionId& src, const SessionId& dst);
    [[nodiscard]] tl::expected<void, ErrorCode> DropSession(
        const SessionId& id);

    // Exact logical owners of this binding, excluding transient readers.
    // Only this diagnostic walks the session roots. Reclamation uses the
    // reference counts on the shared paths and never needs this walk.
    [[nodiscard]] size_t RefCount(const BlockHandle& block) const;

   private:
    friend struct SessionCowTableTestPeer;
    struct Node;
    using Root = std::shared_ptr<const Node>;

    static Root Bind(const Root& root, const BlockHandle& block);
    static const BlockHandle* Find(const Root& root, uint64_t index);

    // Protects root publication and removal. No table access acquires a
    // route lock, and independent tenants never share this lock.
    mutable std::shared_mutex mutex_;
    IncrementalNodeMap<SessionId, Root, TransparentStringHash> roots_;
};

}  // namespace mooncake::metadata
