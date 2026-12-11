#pragma once

// EvictionPolicy: which objects eviction may take memory from, and which of
// their replicas it takes. The evictor enforces what no policy may override,
// that a hard-pinned object or one whose lease has not run out is left alone,
// and asks the policy about the rest.
//
// A policy may also defer an object: take it only when the run falls short of
// its minimum without it (a soft pin, say). The evictor comes back to deferred
// objects once nothing else qualifies, and asks again.

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <ylt/util/tl/expected.hpp>

#include "metadata/object_view.h"
#include "object_metadata.h"
#include "replica.h"
#include "tenant_id.h"

namespace mooncake {
namespace eviction {

using Clock = std::chrono::system_clock;

// An object the evictor may take memory from, as the policy sees it under the
// object's write lock.
struct Candidate {
    metadata::ObjectView object;
    Clock::time_point now;
    // Set when the evictor comes back to an object the policy deferred.
    bool fallback;

    [[nodiscard]] const TenantId& tenant_id() const noexcept {
        return object.tenant_id();
    }
    [[nodiscard]] const std::string& key() const noexcept {
        return object.key();
    }
    [[nodiscard]] const ObjectMetadata& metadata() const noexcept {
        return object.metadata();
    }
};

// The replicas to take off the candidate. Inline storage avoids a heap
// allocation on the common 1–2 replica eviction path.
struct Plan {
    boost::container::small_vector<ReplicaID, 2> release;
};

enum class SkipReason : uint8_t {
    // The index filed the key ahead of its real rank.
    kMoved,
    kHardPinned,
    kLeaseActive,
    // The policy takes it only to make up the minimum; see
    // Candidate::fallback.
    kDeferred,
    // The policy never takes it while soft pinned.
    kSoftPinned,
    // The object's KV cache kind is configured PROTECT.
    kKindProtected,
    // Another component evicts it, such as a managed weight's lifecycle.
    kExternalEvict,
    // No replica the policy would release.
    kNothingToRelease,
};

class EvictionPolicy {
   public:
    // const Decide() alone does not imply thread safety: custom policies may
    // maintain mutable state. Opt in only for independent concurrent keys.
    virtual bool SupportsParallel() const { return false; }

    // The replicas to release from `candidate`, or why it is skipped. It may
    // not change the object.
    [[nodiscard]] virtual tl::expected<Plan, SkipReason> Decide(
        const Candidate& candidate) const = 0;

   protected:
    ~EvictionPolicy() = default;
};

}  // namespace eviction
}  // namespace mooncake
