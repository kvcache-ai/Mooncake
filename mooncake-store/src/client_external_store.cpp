#include "client_service.h"

#include <utility>
#include <glog/logging.h>
#include <ylt/struct_json/json_reader.h>

#include "environ.h"
#include "environment_variables.h"
#include "storage/external/external_store_backend.h"

namespace mooncake {

tl::expected<void, ErrorCode>
Client::InitExternalStoreBackendFromEnvironment() {
    using Variables = ExternalStoreEnvironmentVariables;
    const auto type =
        Environ::ReadOr(Variables::MC_EXTERNAL_STORE_BACKEND, std::string{});
    if (type.empty()) return {};
    ExternalStoreBackend::Options options;
    try {
        struct_json::from_json(
            options, Environ::ReadOr(Variables::MC_EXTERNAL_STORE_OPTIONS,
                                     std::string{"{}"}));
    } catch (const std::exception& error) {
        LOG(ERROR) << "Invalid MC_EXTERNAL_STORE_OPTIONS: " << error.what();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (auto policy = options.find("write_policy"); policy != options.end()) {
        if (policy->second == "both") {
            external_write_policy_ = ExternalWritePolicy::BOTH;
        } else if (policy->second != "either") {
            LOG(ERROR) << "Invalid write_policy: " << policy->second;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    auto backend = CreateExternalStoreBackend(
        type, options, TenantId(master_client_.tenant_id()));
    if (!backend) {
        LOG(ERROR) << "Cannot initialize external store " << type << ": "
                   << backend.error();
        return tl::unexpected(backend.error());
    }
    external_store_backend_ = std::move(*backend);
    return {};
}

bool Client::ShouldGetFromExternalStore(ErrorCode query_error) const {
    return external_store_backend_ &&
           (query_error == ErrorCode::OBJECT_NOT_FOUND ||
            query_error == ErrorCode::REPLICA_IS_NOT_READY);
}

std::vector<tl::expected<int64_t, ErrorCode>> Client::BatchGetExternal(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& targets) {
    auto submitted = BatchGetExternalAsync(keys, targets);
    if (!submitted) {
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(submitted.error()));
    }
    ExternalStoreBackend::TaskOutput output;
    auto statuses = submitted->Wait(output);
    std::vector<tl::expected<int64_t, ErrorCode>> results(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (statuses[i]) {
            results[i] = static_cast<int64_t>(output.actual_sizes[i]);
        } else {
            results[i] = tl::unexpected(statuses[i].error());
        }
    }
    return results;
}

tl::expected<ExternalStoreTaskGuard, ErrorCode> Client::SubmitExternalIO(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices, bool write,
    const std::vector<std::vector<size_t>>* offsets) {
    if (keys.empty() || (write && !external_store_backend_))
        return ExternalStoreTaskGuard{};
    if (!external_store_backend_)
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    return ExternalStoreTaskGuard::Submit(external_store_backend_,
                                          pinned_buffer_pool_, keys, slices,
                                          write, offsets);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode> Client::BatchGetExternalAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& targets) {
    return SubmitExternalIO(keys, targets, /*write=*/false);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchGetExternalRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& targets,
    const std::vector<std::vector<size_t>>& source_offsets) {
    return SubmitExternalIO(keys, targets, /*write=*/false, &source_offsets);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchExistsExternalAsync(const std::vector<ObjectKey>& keys) {
    if (keys.empty()) return ExternalStoreTaskGuard{};
    if (!external_store_backend_)
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto submitted = external_store_backend_->BatchExistsAsync(keys);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
}

std::vector<tl::expected<Client::ExternalObjectInfo, ErrorCode>>
Client::BatchQueryExternal(const std::vector<ObjectKey>& keys) {
    if (keys.empty()) return {};
    auto submitted = BatchExistsExternalAsync(keys);
    if (!submitted) {
        return std::vector<tl::expected<ExternalObjectInfo, ErrorCode>>(
            keys.size(), tl::unexpected(submitted.error()));
    }
    ExternalStoreBackend::TaskOutput output;
    auto statuses = submitted->Wait(output);
    std::vector<tl::expected<ExternalObjectInfo, ErrorCode>> results(
        keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!statuses[i]) {
            results[i] = tl::unexpected(statuses[i].error());
            continue;
        }
        auto& info = *results[i];
        info.exists = output.exists[i] != 0;
        if (info.exists && i < output.object_sizes.size() &&
            output.object_sizes[i] != 0) {
            info.size = output.object_sizes[i];
        }
    }
    return results;
}

tl::expected<ExternalStoreTaskGuard, ErrorCode> Client::BatchPutExternalAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources) {
    return SubmitExternalIO(keys, sources, /*write=*/true);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchPutExternalRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources,
    const std::vector<std::vector<size_t>>& target_offsets) {
    return SubmitExternalIO(keys, sources, /*write=*/true, &target_offsets);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchRemoveExternalAsync(const std::vector<ObjectKey>& keys) {
    if (keys.empty() || !external_store_backend_)
        return ExternalStoreTaskGuard{};
    auto submitted = external_store_backend_->BatchRemoveAsync(keys);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
}

}  // namespace mooncake
