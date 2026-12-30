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
    const auto* begin = reinterpret_cast<const uint8_t*>(data.data());
    std::vector<uint8_t> buffer(begin, begin + data.size());
    return impl_->s3_helper_.UploadBufferMultipart(key, buffer);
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
    return impl_->s3_helper_.DeleteObject(key);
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

#include <algorithm>
#include <atomic>
#include <span>
#include <stdexcept>
#include <vector>

#include <glog/logging.h>

#include "common/fork_join_pool.h"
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

tl::expected<void, std::string> S3SnapshotObjectStore::DownloadString(
    const std::string& key, std::string& data) {
    auto res = impl_->adapter_.GetObjectRaw(key, data);
    if (!res) {
        if (res.error() == ErrorCode::FILE_NOT_FOUND) {
            return tl::make_unexpected("S3 object not found: " + key);
        }
        return tl::make_unexpected("S3 GET failed for key=" + key + ": " +
                                   toString(res.error()));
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
    const auto& keys = *listed;
    if (keys.size() <= 4) {
        for (const auto& key : keys) {
            auto del = impl_->adapter_.DeleteObjectRaw(key);
            if (!del) {
                return tl::make_unexpected("S3 DELETE failed for key=" + key +
                                           ": " + toString(del.error()));
            }
        }
        return {};
    }

    constexpr size_t kMaxDeleteWorkers = 8;
    const size_t workers = std::min(kMaxDeleteWorkers, keys.size());
    std::atomic<size_t> next_idx{0};
    std::atomic<bool> failed{false};
    std::string first_error;
    RunParallelThreads(workers, [&](size_t) {
        while (!failed.load(std::memory_order_acquire)) {
            const size_t idx = next_idx.fetch_add(1, std::memory_order_relaxed);
            if (idx >= keys.size()) {
                break;
            }
            auto del = impl_->adapter_.DeleteObjectRaw(keys[idx]);
            if (!del) {
                if (!failed.exchange(true, std::memory_order_acq_rel)) {
                    first_error = "S3 DELETE failed for key=" + keys[idx] +
                                  ": " + toString(del.error());
                }
                break;
            }
        }
    });
    if (failed.load(std::memory_order_acquire)) {
        return tl::make_unexpected(std::move(first_error));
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
            // A bodyless HEAD 404 cannot distinguish a missing key from a
            // missing/inaccessible bucket; verify the bucket on this cold path.
            auto bucket = impl_->adapter_.HeadBucketRaw();
            if (!bucket) {
                if (bucket.error() == ErrorCode::FILE_NOT_FOUND) {
                    return tl::make_unexpected(
                        "S3 bucket not found while inspecting key=" + key);
                }
                return tl::make_unexpected(
                    "S3 bucket check failed while inspecting key=" + key +
                    ": " + toString(bucket.error()));
            }
            return tl::make_unexpected("S3 object not found: " + key);
        }
        return tl::make_unexpected("S3 HEAD failed for key=" + key + ": " +
                                   toString(size.error()));
    }
    return SnapshotObjectInspection{.stored_size = *size,
                                    .crc32c = std::nullopt};
}

bool S3SnapshotObjectStore::IsNotFoundError(const std::string& error) const {
    return error.starts_with("S3 object not found: ");
}

std::string S3SnapshotObjectStore::GetConnectionInfo() const {
    return impl_->adapter_.GetConnectionSummary();
}

}  // namespace mooncake

#endif  // HAVE_AWS_SDK / HAVE_S3_ADAPTER
