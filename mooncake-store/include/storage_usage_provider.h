#pragma once

#include "segment/usage.h"

namespace mooncake {

class StorageUsageProvider {
   public:
    virtual ~StorageUsageProvider() = default;
    [[nodiscard]] virtual TieredStorageUsageSnapshot GetStorageUsageSnapshot()
        const = 0;
};

}  // namespace mooncake
