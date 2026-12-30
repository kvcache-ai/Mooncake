#pragma once

#include "metadata/object_route.h"
#include "tenant_id.h"

namespace mooncake {
namespace metadata {

// Observes object state transitions across write guards and teardowns on a
// namespace's route, under the held key's write lock (leaf locks only).
class NamespaceObserver {
   public:
    virtual ~NamespaceObserver() = default;
    virtual void OnBeforeTearDown(const TenantId& /*tenant_id*/,
                                  const route::WriteGuard& /*guard*/) {}
    virtual void OnWriteRelease(const TenantId& tenant_id,
                                const route::WriteGuard& guard) = 0;
};

}  // namespace metadata
}  // namespace mooncake
