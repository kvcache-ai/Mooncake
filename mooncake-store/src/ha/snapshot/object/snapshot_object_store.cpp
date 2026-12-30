#include "ha/snapshot/object/snapshot_object_store.h"

#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#if defined(HAVE_AWS_SDK) || defined(HAVE_S3_ADAPTER)
#include "ha/snapshot/object/backends/s3/s3_snapshot_object_store.h"
#endif

namespace mooncake {

SnapshotObjectStoreType ParseSnapshotObjectStoreType(
    const std::string& type_str) {
#if defined(HAVE_AWS_SDK) || defined(HAVE_S3_ADAPTER)
    if (type_str == "s3" || type_str == "S3") {
        return SnapshotObjectStoreType::S3;
    }
#else
    if (type_str == "s3" || type_str == "S3") {
        throw std::invalid_argument(
            "S3 snapshot object store requested but neither AWS SDK nor "
            "S3 REST adapter is available. Please rebuild with HAVE_AWS_SDK "
            "or CURL/OpenSSL, or use the 'local' object store.");
    }
#endif
    if (type_str == "local" || type_str == "LOCAL") {
        return SnapshotObjectStoreType::LOCAL_FILE;
    }

    // Unknown object store type - fail fast.
    throw std::invalid_argument("Unknown snapshot object store type: '" +
                                type_str + "'");
}

std::unique_ptr<SnapshotObjectStore> SnapshotObjectStore::Create(
    SnapshotObjectStoreType type) {
    switch (type) {
#if defined(HAVE_AWS_SDK) || defined(HAVE_S3_ADAPTER)
        case SnapshotObjectStoreType::S3:
            return std::make_unique<S3SnapshotObjectStore>();
#else
        case SnapshotObjectStoreType::S3:
            throw std::runtime_error(
                "S3 snapshot object store requested but neither AWS SDK nor "
                "S3 REST adapter is available. Please rebuild with "
                "HAVE_AWS_SDK or CURL/OpenSSL, or use the 'local' object "
                "store.");
#endif
        case SnapshotObjectStoreType::LOCAL_FILE:
            return std::make_unique<LocalFileSnapshotObjectStore>();
        default:
            throw std::invalid_argument("Unknown snapshot object store type");
    }
}

}  // namespace mooncake
