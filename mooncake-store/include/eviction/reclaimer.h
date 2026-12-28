#pragma once

// Reclaimer: takes the replicas a plan names off an object, and decides
// nothing about which. How the memory goes is the reclaimer's: freed on the
// spot, recorded in the OpLog and freed once durable, or copied to local disk
// first (OffloadingReclaimer, layered over one of the others). What came of it
// is the Effect it returns.

#include <chrono>

#include <ylt/util/tl/expected.hpp>

#include "eviction/policy.h"
#include "eviction/report.h"
#include "metadata/namespace.h"
#include "metadata/object_route.h"
#include "types.h"

namespace mooncake {
namespace eviction {

class Reclaimer {
   public:
    // Opt in only when Apply/TearDown are independent across keys and do not
    // depend on the run-wide so_far report (offload caps/OpLog stay serial).
    virtual bool SupportsParallel() const { return false; }

    // Called without the key lock after Apply fails. True asks the evictor to
    // reacquire the same publication and rebuild its plan before retrying.
    virtual bool WaitForRetry(ErrorCode, std::chrono::milliseconds) {
        return false;
    }

    // Takes `plan`'s replicas off the object `hold` holds, under that write
    // lock, which it neither lets go nor uses to reach the route. `so_far` is
    // what the run has done before this object. An error means nothing was
    // taken; WaitForRetry decides whether the run stops or retries.
    [[nodiscard]] virtual tl::expected<Effect, ErrorCode> Apply(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const Plan& plan, const Report& so_far) = 0;
    // Tears down the object `hold` holds, which reclaiming left with nothing
    // valid, under the lock Apply ran under.
    virtual void TearDown(metadata::Namespace& ns,
                          const route::WriteGuard& hold) = 0;

   protected:
    ~Reclaimer() = default;
};

}  // namespace eviction
}  // namespace mooncake
