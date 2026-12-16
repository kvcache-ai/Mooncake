#pragma once

#include <memory>
#include <string>

#include "storage/distributed/object_storage_adapter.h"

namespace mooncake {
std::unique_ptr<ObjectStorageAdapter> MakeNixlS3Adapter(
    const std::string& prefix);
}  // namespace mooncake
