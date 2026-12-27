#pragma once

#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <ylt/util/tl/expected.hpp>

#include "object_metadata.h"

namespace mooncake {

// Caller holds the write guard throughout. Submission only enqueues the
// record. Its durable callback must reacquire this key before detaching.
// Keep the exact selection stable even when eligibility depends on liveness.
template <class Select, class Submit>
tl::expected<size_t, ErrorCode> MarkAndCommitRemoval(ObjectMetadata& metadata,
                                                     const Select& select,
                                                     Submit&& submit) {
    boost::container::small_vector<Replica*, 4> selected;
    std::vector<ReplicaID> ids;
    metadata.VisitReplicas(select, [&](Replica& replica) {
        selected.push_back(&replica);
        ids.push_back(replica.id());
    });
    // A revoke may name a medium that the writer never allocated. There
    // is no post-image to persist for an empty selection.
    if (selected.empty()) return size_t{0};
    auto result = std::forward<Submit>(submit)(std::move(ids));
    if (!result) return tl::make_unexpected(result.error());
    for (auto* replica : selected) replica->mark_removed();
    return selected.size();
}

}  // namespace mooncake
