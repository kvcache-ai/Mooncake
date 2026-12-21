#include "storage/distributed/hf3fs_kvcache/hf3fs_kvcache_object_storage_adapter.h"
#include "storage/distributed/indexed_results.h"
#include "storage/distributed/iovec_util.h"

#include <utility>

namespace mooncake {

Hf3fsKvCacheObjectStorageAdapter::Hf3fsKvCacheObjectStorageAdapter(
    Hf3fsKvCacheOptions options)
    : options_(std::move(options)) {}

Hf3fsKvCacheObjectStorageAdapter::Hf3fsKvCacheObjectStorageAdapter(
    std::unique_ptr<Hf3fsKvCacheDriver> driver, Hf3fsKvCacheOptions options)
    : options_(std::move(options)), driver_(std::move(driver)) {}

Hf3fsKvCacheObjectStorageAdapter::~Hf3fsKvCacheObjectStorageAdapter() =
    default;

tl::expected<void, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::Init() {
    if (initialized_) return {};
    if (!driver_) driver_ = CreateHf3fsKvCacheDriver();
    if (!driver_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    auto init = driver_->Init(options_);
    if (!init) return init;
    initialized_ = true;
    return {};
}

tl::expected<void, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::Put(
    const std::string& logical_key, std::span<const char> data) {
    iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(logical_key, &iov, data.empty() ? 0 : 1);
}

tl::expected<void, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::PutV(
    const std::string& logical_key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{logical_key, iov, iovcnt}});
    if (results.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>>
Hf3fsKvCacheObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results(
        requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    std::vector<Hf3fsKvCachePut> accepted;
    std::vector<size_t> indexes;
    accepted.reserve(requests.size());
    indexes.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        const auto bytes = GetIovecSize(request.iov, request.iovcnt);
        if (request.logical_key.empty() || !bytes || *bytes == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        accepted.push_back(Hf3fsKvCachePut{request.logical_key, request.iov,
                                           request.iovcnt, *bytes});
        indexes.push_back(i);
    }
    if (indexes.empty()) return results;
    if (!initialized_ || !driver_) {
        SetIndexedErrors(indexes, results,
                         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return results;
    }
    ScatterIndexedResults(indexes, driver_->Put(accepted), results);
    return results;
}

tl::expected<size_t, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::Get(
    const std::string& logical_key, void* buf, size_t len) {
    auto results = GetBatch({{logical_key, buf, len}});
    if (results.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return std::move(results.front());
}

std::vector<tl::expected<size_t, ErrorCode>>
Hf3fsKvCacheObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    std::vector<tl::expected<size_t, ErrorCode>> results(
        requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    std::vector<Hf3fsKvCacheGet> accepted;
    std::vector<size_t> indexes;
    accepted.reserve(requests.size());
    indexes.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (request.logical_key.empty() || request.buffer == nullptr ||
            request.size == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        accepted.push_back(
            Hf3fsKvCacheGet{request.logical_key, request.buffer, request.size});
        indexes.push_back(i);
    }
    if (indexes.empty()) return results;
    if (!initialized_ || !driver_) {
        SetIndexedErrors(indexes, results,
                         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return results;
    }
    ScatterIndexedResults(
        indexes, driver_->Get(accepted), results,
        [&](tl::expected<size_t, ErrorCode> result, size_t i) {
            if (!result) return std::move(result);
            if (*result != accepted[i].size) {
                return tl::expected<size_t, ErrorCode>(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
            }
            return std::move(result);
        });
    return results;
}

tl::expected<bool, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::Exists(
    const std::string& logical_key) {
    if (logical_key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!initialized_ || !driver_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const std::string_view key(logical_key);
    auto checked = driver_->Exists(std::span<const std::string_view>(&key, 1));
    if (checked.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return std::move(checked.front());
}

tl::expected<void, ErrorCode> Hf3fsKvCacheObjectStorageAdapter::Delete(
    const std::string& logical_key) {
    auto results = DeleteBatch(std::span<const std::string>(&logical_key, 1));
    if (results.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return std::move(results.front());
}

ObjectStorageIoResults Hf3fsKvCacheObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> logical_keys) {
    ObjectStorageIoResults results(
        logical_keys.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    std::vector<std::string_view> accepted;
    std::vector<size_t> indexes;
    accepted.reserve(logical_keys.size());
    indexes.reserve(logical_keys.size());
    for (size_t i = 0; i < logical_keys.size(); ++i) {
        if (logical_keys[i].empty()) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        accepted.emplace_back(logical_keys[i]);
        indexes.push_back(i);
    }
    if (indexes.empty()) return results;
    if (!initialized_ || !driver_) {
        SetIndexedErrors(indexes, results,
                         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return results;
    }
    ScatterIndexedResults(indexes, driver_->Delete(accepted), results);
    return results;
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
Hf3fsKvCacheObjectStorageAdapter::ListKeys() {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

}  // namespace mooncake
