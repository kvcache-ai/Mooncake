#pragma once

// Object lifecycle hooks run under the key's write lock. A policy accounts
// for the object's footprint and can refuse growth before allocation.
//
// The core calls each method at a fixed point and under fixed locks, written
// on the method. One that runs under a key's lock may take only leaf locks: it
// must not reach the core again, take master_state_mutex_ or client_mutex_,
// or lock another key.

#include <cstdint>

#include <ylt/util/tl/expected.hpp>

#include "metadata/object_route.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

// What a policy hangs on a namespace when the core creates it. The core keeps
// it with the namespace and hands it back on every object-level call, so the
// policy needs no lookup of its own.
class PolicyAttachment {
   public:
    virtual ~PolicyAttachment() = default;
};

// What an object-level call sees: the namespace, the policy's attachment to
// it, and the key's write lock. `guard.owner_state().policy_words` are what the
// policy keeps on the key; they survive the objects published under the key
// and must be zero once the key holds none.
struct PolicyContext {
    const TenantId& tenant_id;
    PolicyAttachment* attachment;
    const route::WriteGuard& guard;
};

class NamespacePolicy {
   public:
    virtual ~NamespacePolicy() = default;

    // The object under `ctx.guard` is about to take `bytes` more memory (a new
    // write, a replica copy, a promotion); runs under the key's write lock
    // before the core allocates. An error refuses the growth. Zero bytes asks
    // only whether the namespace admits writes.
    virtual tl::expected<void, ErrorCode> OnGrow(const PolicyContext& ctx,
                                                 uint64_t bytes) {
        (void)ctx;
        (void)bytes;
        return {};
    }

    // The object under `ctx.guard` is about to give up its replicas and be
    // replaced, under this same lock, by a new write of the key (an upsert
    // that reallocates). Runs while the old replicas are still attached.
    virtual void OnReplace(const PolicyContext& ctx) { (void)ctx; }

    // The object under `ctx.guard` is about to be torn down for good, not
    // replaced. Runs before the teardown.
    virtual void OnTearDown(const PolicyContext& ctx) { (void)ctx; }

    // A write lock on a key is being released, with the lock still held; the
    // key may hold an object or none. Cannot fail.
    virtual void OnWriteRelease(const PolicyContext& ctx) { (void)ctx; }
};

}  // namespace mooncake
