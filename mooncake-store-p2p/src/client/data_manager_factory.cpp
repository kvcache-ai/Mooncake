#include "client/data_manager_factory.h"

#include <algorithm>
#include <cctype>
#include <regex>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "client/tiered_cache/tiered_backend.h"
#include "client/data_manager/v1/data_manager_v1.h"
#include "client/data_manager/v2/data_manager_v2.h"

namespace mooncake {

std::optional<DataManagerVersion> ParseDataManagerVersion(
    std::string_view text) {
    std::string lowered(text);
    std::transform(
        lowered.begin(), lowered.end(), lowered.begin(),
        [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    if (lowered == "v1" || lowered == "1") return DataManagerVersion::kV1;
    if (lowered == "v2" || lowered == "2") return DataManagerVersion::kV2;
    return std::nullopt;
}

const char* ToString(DataManagerVersion version) {
    switch (version) {
        case DataManagerVersion::kV1:
            return "v1";
        case DataManagerVersion::kV2:
            return "v2";
    }
    return "unknown";
}

namespace {

tl::expected<std::unique_ptr<DataManager>, ErrorCode> CreateV1(
    const DataManagerConfig& config,
    std::shared_ptr<TransferEngine> transfer_engine,
    MetadataCallbacks callbacks, const DataManagerMetrics& metrics) {
    auto tiered_backend =
        std::make_unique<TieredBackend>(config.v1_lock_shard_count);
    TransferEngine* tier_engine = config.register_tiers_with_transfer_engine
                                      ? transfer_engine.get()
                                      : nullptr;
    auto init_result = tiered_backend->Init(
        config.tier_config, tier_engine, std::move(callbacks.add_replica),
        std::move(callbacks.remove_replica), std::move(callbacks.segment_sync),
        metrics.tier_metric, metrics.key_retention);
    if (!init_result) {
        LOG(ERROR) << "Failed to init TieredBackend: " << init_result.error();
        return tl::make_unexpected(init_result.error());
    }

    auto data_manager = std::make_unique<DataManagerV1>(
        std::move(tiered_backend), std::move(transfer_engine),
        config.v1_lock_shard_count, config.local_transfer, config.key_lease);
    if (callbacks.rectify_route) {
        data_manager->SetRectifyCallback(std::move(callbacks.rectify_route));
    }
    return data_manager;
}

tl::expected<std::unique_ptr<DataManager>, ErrorCode> CreateV2(
    const DataManagerConfig& config,
    std::shared_ptr<TransferEngine> transfer_engine,
    MetadataCallbacks callbacks, const DataManagerMetrics& metrics) {
    auto v2_config = v2::ParseDataManagerV2Config(
        config.tier_config, config.local_transfer, config.key_lease);
    if (!v2_config) {
        return tl::make_unexpected(v2_config.error());
    }
    // Either the outer caller or a local-only tier file may opt out. Do not
    // overwrite the parsed file value with the outer config's default true.
    v2_config->register_tiers_with_transfer_engine =
        config.register_tiers_with_transfer_engine &&
        v2_config->register_tiers_with_transfer_engine;
    // Only when the caller asked for it. ParseDataManagerV2Config has already
    // read and validated the tier configuration's own value; overwriting it
    // unconditionally is what made that knob dead.
    if (config.stop_drain_timeout.has_value()) {
        v2_config->stop_drain_timeout = *config.stop_drain_timeout;
    }

    auto data_manager = std::make_unique<v2::DataManagerV2>(
        *v2_config, std::move(transfer_engine), std::move(callbacks),
        metrics.tier_metric, metrics.key_retention);
    auto initialized = data_manager->Init();
    if (!initialized) {
        return tl::make_unexpected(initialized.error());
    }
    return data_manager;
}

}  // namespace

tl::expected<std::unique_ptr<DataManager>, ErrorCode> CreateDataManager(
    const DataManagerConfig& config,
    std::shared_ptr<TransferEngine> transfer_engine,
    MetadataCallbacks callbacks, DataManagerMetrics metrics) {
    if (!transfer_engine) {
        LOG(ERROR) << "CreateDataManager: transfer_engine must not be null";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    LOG(INFO) << "Creating DataManager, version=" << ToString(config.version);
    switch (config.version) {
        case DataManagerVersion::kV1:
            return CreateV1(config, std::move(transfer_engine),
                            std::move(callbacks), metrics);
        case DataManagerVersion::kV2:
            return CreateV2(config, std::move(transfer_engine),
                            std::move(callbacks), metrics);
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

void DataManager::NotifyWriteInput(std::string_view key,
                                   std::span<const Slice> slices,
                                   bool known_host) const noexcept {
    if (!write_input_observer_) return;
    try {
        write_input_observer_(key, slices, known_host);
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "Optional write observer failed for key=" << key;
    }
}

void DataManager::NotifyWriteInput(std::string_view key, void* data,
                                   size_t size) const noexcept {
    if (data == nullptr || size == 0) return;
    const Slice slice{data, size};
    NotifyWriteInput(key, std::span<const Slice>(&slice, 1), true);
}

tl::expected<long, ErrorCode> DataManager::RemoveByRegex(
    const std::regex& pattern) {
    // Collect distinct keys before mutating the index.
    std::set<ObjectKey> keys;
    ForEachKeyBatch([&](std::vector<ReplicaLocation>&& batch) {
        for (auto& replica : batch) {
            if (std::regex_search(replica.key, pattern)) {
                keys.insert(std::move(replica.key));
            }
        }
        return true;
    });

    long removed = 0;
    ErrorCode first_error = ErrorCode::OK;
    for (const auto& key : keys) {
        auto result = Delete(key);
        if (result) {
            ++removed;
        } else if (result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "RemoveByRegex: failed to delete key=" << key
                       << ", error=" << result.error();
            if (first_error == ErrorCode::OK) first_error = result.error();
        }
    }
    if (first_error != ErrorCode::OK) {
        LOG(ERROR) << "RemoveByRegex incomplete, removed_local_keys=" << removed
                   << ", error=" << first_error;
        return tl::unexpected(first_error);
    }
    return removed;
}

}  // namespace mooncake
