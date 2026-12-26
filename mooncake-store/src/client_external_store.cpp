#include "client_service.h"

#include <unordered_map>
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
    const auto plugin_path =
        Environ::ReadOr(Variables::MC_EXTERNAL_STORE_PLUGIN, std::string{});
    if (plugin_path.empty()) return {};
    std::unordered_map<std::string, std::string> options;
    try {
        struct_json::from_json(
            options, Environ::ReadOr(Variables::MC_EXTERNAL_STORE_OPTIONS,
                                     std::string{"{}"}));
    } catch (const std::exception& error) {
        LOG(ERROR) << "Invalid MC_EXTERNAL_STORE_OPTIONS: " << error.what();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto backend =
        ExternalStoreBackend::Open(plugin_path, options["config_path"],
                                   TenantId(master_client_.tenant_id()));
    if (!backend) return tl::unexpected(backend.error());
    external_store_backend_ = std::move(*backend);
    return {};
}

bool Client::ShouldGetFromExternalStore(ErrorCode query_error) const {
    return external_store_backend_ &&
           (query_error == ErrorCode::OBJECT_NOT_FOUND ||
            query_error == ErrorCode::REPLICA_IS_NOT_READY);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode> Client::BatchGetExternalAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& targets) {
    if (keys.empty()) return ExternalStoreTaskGuard{};
    if (!external_store_backend_)
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto submitted = external_store_backend_->BatchGetAsync(keys, targets);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchGetExternalRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& targets,
    const std::vector<std::vector<size_t>>& source_offsets) {
    if (keys.empty()) return ExternalStoreTaskGuard{};
    if (!external_store_backend_)
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto submitted = external_store_backend_->BatchGetRangesAsync(
        keys, targets, source_offsets);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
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
    if (keys.empty() || !external_store_backend_)
        return ExternalStoreTaskGuard{};
    auto submitted = external_store_backend_->BatchPutAsync(keys, sources);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
}

tl::expected<ExternalStoreTaskGuard, ErrorCode>
Client::BatchPutExternalRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources,
    const std::vector<std::vector<size_t>>& target_offsets) {
    if (keys.empty() || !external_store_backend_)
        return ExternalStoreTaskGuard{};
    auto submitted = external_store_backend_->BatchPutRangesAsync(
        keys, sources, target_offsets);
    if (!submitted) return tl::unexpected(submitted.error());
    return ExternalStoreTaskGuard(external_store_backend_, *submitted);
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
