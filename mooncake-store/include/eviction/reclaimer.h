#pragma once

// Reclaimer: takes the replicas a plan names off an object, and decides
// nothing about which. How the memory goes is the reclaimer's: freed on the
// spot, recorded in the OpLog and freed once durable, or copied to local disk
// first (OffloadingReclaimer, layered over one of the others). What came of it
// is the Effect it returns.

#include <ylt/util/tl/expected.hpp>

#include "eviction/policy.h"
#include "eviction/report.h"
#include "metadata/namespace.h"
#include "metadata/object_route.h"
#include "types.h"

namespace mooncake {
class DeferredRelease;
namespace eviction {

class Reclaimer {
   public:
    // Opt in only when Apply/TearDown are independent across keys and do not
    // depend on the run-wide so_far report (offload caps/OpLog stay serial).
    virtual bool SupportsParallel() const { return false; }

    // Takes `plan`'s replicas off the object `hold` holds, under that write
    // lock, which it neither lets go nor uses to reach the route. `so_far` is
    // what the run has done before this object. An error, from an OpLog
    // write, means nothing was taken and the run stops.
    [[nodiscard]] virtual tl::expected<Effect, ErrorCode> Apply(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const Plan& plan, const Report& so_far) = 0;
    // Tears down the object `hold` holds, which reclaiming left with nothing
    // valid, under the lock Apply ran under. The caller keeps release alive
    // until after it drops the guard.
    virtual void TearDown(metadata::Namespace& ns,
                          const route::WriteGuard& hold,
                          DeferredRelease& release) = 0;

   protected:
    ~Reclaimer() = default;
};

}  // namespace eviction
}  // namespace mooncake
