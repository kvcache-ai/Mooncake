#include "ha/snapshot/object/backends/s3/s3_snapshot_object_store.h"

#ifdef HAVE_AWS_SDK

#include <glog/logging.h>

#include "common/s3_helper.h"

namespace mooncake {

class S3SnapshotObjectStore::Impl {
   public:
    Impl() : initialized_(InitializeOnce()), s3_helper_("", "", "") {}

    ~Impl() { S3Helper::ShutdownAPI(); }

   private:
    static bool InitializeOnce() {
        S3Helper::InitAPI();
        return true;
    }

    bool initialized_;

   public:
    S3Helper s3_helper_;
};

S3SnapshotObjectStore::~S3SnapshotObjectStore() = default;

S3SnapshotObjectStore::S3SnapshotObjectStore()
    : impl_(std::make_unique<Impl>()) {
    LOG(INFO) << "S3SnapshotObjectStore initialized";
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadBuffer(
    const std::string& key, const std::vector<uint8_t>& buffer) {
    return impl_->s3_helper_.UploadBufferMultipart(key, buffer);
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadBytes(
    const std::string& key, std::string_view data) {
    std::vector<uint8_t> buffer(
        reinterpret_cast<const uint8_t*>(data.data()),
        reinterpret_cast<const uint8_t*>(data.data()) + data.size());
    return UploadBuffer(key, buffer);
}

tl::expected<void, std::string> S3SnapshotObjectStore::DownloadBuffer(
    const std::string& key, std::vector<uint8_t>& buffer) {
    return impl_->s3_helper_.DownloadBufferMultipart(key, buffer);
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadString(
    const std::string& key, const std::string& data) {
    return impl_->s3_helper_.UploadString(key, data);
}

tl::expected<void, std::string> S3SnapshotObjectStore::DownloadString(
    const std::string& key, std::string& data) {
    return impl_->s3_helper_.DownloadString(key, data);
}

tl::expected<void, std::string> S3SnapshotObjectStore::DeleteObject(
    const std::string& key) {
    return impl_->s3_helper_.DeleteObjectsWithPrefix(key);
}

tl::expected<void, std::string> S3SnapshotObjectStore::DeleteObjectsWithPrefix(
    const std::string& prefix) {
    return impl_->s3_helper_.DeleteObjectsWithPrefix(prefix);
}

tl::expected<void, std::string> S3SnapshotObjectStore::ListObjectsWithPrefix(
    const std::string& prefix, std::vector<std::string>& object_keys) {
    return impl_->s3_helper_.ListObjectsWithPrefix(prefix, object_keys);
}

tl::expected<SnapshotObjectInspection, std::string>
S3SnapshotObjectStore::InspectObject(const std::string& key) {
    SnapshotObjectInspection inspection;
    auto result = impl_->s3_helper_.InspectObject(key, inspection.stored_size,
                                                  inspection.crc32c);
    if (!result) {
        return tl::make_unexpected(std::move(result.error()));
    }
    return inspection;
}

bool S3SnapshotObjectStore::IsNotFoundError(const std::string& error) const {
    return S3Helper::IsNotFoundError(error);
}

std::string S3SnapshotObjectStore::GetConnectionInfo() const {
    return impl_->s3_helper_.GetConnectionInfo();
}

}  // namespace mooncake

#elif defined(HAVE_S3_ADAPTER)

#include <cstring>
#include <span>
#include <stdexcept>

#include <glog/logging.h>

#include "storage/distributed/s3_adapter.h"

namespace mooncake {

class S3SnapshotObjectStore::Impl {
   public:
    Impl() : adapter_("") {
        auto init = adapter_.Init();
        if (!init) {
            throw std::runtime_error(
                "Failed to initialize REST S3 snapshot object store: " +
                toString(init.error()));
        }
    }

    S3ObjectStorageAdapter adapter_;
};

S3SnapshotObjectStore::~S3SnapshotObjectStore() = default;

S3SnapshotObjectStore::S3SnapshotObjectStore()
    : impl_(std::make_unique<Impl>()) {
    LOG(INFO) << "S3SnapshotObjectStore initialized via REST S3 adapter ("
              << impl_->adapter_.GetConnectionSummary() << ")";
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadBuffer(
    const std::string& key, const std::vector<uint8_t>& buffer) {
    return UploadBytes(
        key, std::string_view(reinterpret_cast<const char*>(buffer.data()),
                              buffer.size()));
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadBytes(
    const std::string& key, std::string_view data) {
    auto res = impl_->adapter_.PutObjectRaw(
        key, std::span<const char>(data.data(), data.size()));
    if (!res) {
        return tl::make_unexpected("S3 PUT failed for key=" + key + ": " +
                                   toString(res.error()));
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::DownloadBuffer(
    const std::string& key, std::vector<uint8_t>& buffer) {
    std::string raw;
    auto res = impl_->adapter_.GetObjectRaw(key, raw);
    if (!res) {
        if (res.error() == ErrorCode::FILE_NOT_FOUND) {
            return tl::make_unexpected("S3 object not found: " + key);
        }
        return tl::make_unexpected("S3 GET failed for key=" + key + ": " +
                                   toString(res.error()));
    }
    buffer.resize(raw.size());
    if (!raw.empty()) {
        std::memcpy(buffer.data(), raw.data(), raw.size());
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::UploadString(
    const std::string& key, const std::string& data) {
    auto res = impl_->adapter_.PutObjectRaw(
        key, std::span<const char>(data.data(), data.size()));
    if (!res) {
        return tl::make_unexpected("S3 PUT string failed for key=" + key +
                                   ": " + toString(res.error()));
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::DownloadString(
    const std::string& key, std::string& data) {
    auto res = impl_->adapter_.GetObjectRaw(key, data);
    if (!res) {
        if (res.error() == ErrorCode::FILE_NOT_FOUND) {
            return tl::make_unexpected("S3 object not found: " + key);
        }
        return tl::make_unexpected("S3 GET string failed for key=" + key +
                                   ": " + toString(res.error()));
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::DeleteObject(
    const std::string& key) {
    auto res = impl_->adapter_.DeleteObjectRaw(key);
    if (!res) {
        return tl::make_unexpected("S3 DELETE failed for key=" + key + ": " +
                                   toString(res.error()));
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::DeleteObjectsWithPrefix(
    const std::string& prefix) {
    auto listed = impl_->adapter_.ListObjectsRawPrefix(prefix);
    if (!listed) {
        return tl::make_unexpected("S3 LIST failed for prefix=" + prefix +
                                   ": " + toString(listed.error()));
    }
    for (const auto& key : *listed) {
        auto del = impl_->adapter_.DeleteObjectRaw(key);
        if (!del) {
            return tl::make_unexpected("S3 DELETE failed for key=" + key +
                                       ": " + toString(del.error()));
        }
    }
    return {};
}

tl::expected<void, std::string> S3SnapshotObjectStore::ListObjectsWithPrefix(
    const std::string& prefix, std::vector<std::string>& object_keys) {
    auto listed = impl_->adapter_.ListObjectsRawPrefix(prefix);
    if (!listed) {
        return tl::make_unexpected("S3 LIST failed for prefix=" + prefix +
                                   ": " + toString(listed.error()));
    }
    object_keys = std::move(*listed);
    return {};
}

tl::expected<SnapshotObjectInspection, std::string>
S3SnapshotObjectStore::InspectObject(const std::string& key) {
    auto size = impl_->adapter_.GetObjectSizeRaw(key);
    if (!size) {
        if (size.error() == ErrorCode::FILE_NOT_FOUND) {
            return tl::make_unexpected("S3 object not found: " + key);
        }
        return tl::make_unexpected("S3 HEAD failed for key=" + key + ": " +
                                   toString(size.error()));
    }
    return SnapshotObjectInspection{.stored_size = *size,
                                    .crc32c = std::nullopt};
}

bool S3SnapshotObjectStore::IsNotFoundError(const std::string& error) const {
    return error.find("not found") != std::string::npos ||
           error.find("NotFound") != std::string::npos ||
           error.find("NoSuchKey") != std::string::npos;
}

std::string S3SnapshotObjectStore::GetConnectionInfo() const {
    return impl_->adapter_.GetConnectionSummary();
}

}  // namespace mooncake

#endif  // HAVE_AWS_SDK / HAVE_S3_ADAPTER
