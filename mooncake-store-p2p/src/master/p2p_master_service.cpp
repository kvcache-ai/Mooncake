#include "master/p2p_master_service.h"

#include <algorithm>
#include <iterator>
#include <random>
#include <regex>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <utility>

#include <glog/logging.h>

#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"
#include "ha/oplog/oplog_store_factory.h"
#include "ha/oplog/p2p_oplog_types.h"
#include "master/p2p_client_meta.h"
#include "master/p2p_master_metric_manager.h"

namespace mooncake {

P2PMasterService::~P2PMasterService() {
    // Expiry callbacks access metadata members. Stop them before teardown.
    if (client_manager_) {
        client_manager_->Stop();
    }
}

P2PMasterService::P2PMasterService(const P2PMasterConfig& config,
                                   ViewVersionId view_version)
    : max_client_per_key_(config.routes.max_clients_per_key),
      kvcs_index_max_bytes_(config.kvcs_index_max_bytes),
      kvcs_probe_batch_size_(
          std::clamp(config.kvcs_probe_batch_size, uint32_t{1},
                     P2PMasterConfig::kMaxKvcsProbeBatchSize)),
      kvcs_enabled_(config.kvcs_enabled && config.kvcs_index_max_bytes != 0),
      kvcs_probe_next_(kvcs_scan_order_.end()),
      kvcs_probe_last_(kvcs_scan_order_.end()),
      enable_async_oplog_write_(ParseOpLogStoreType(config.oplog.store_type) ==
                                OpLogStoreType::REDIS),
      view_version_(view_version) {
    if (config.oplog.enabled) {
        auto store_type = ParseOpLogStoreType(config.oplog.store_type);
        const std::string& store_location = store_type == OpLogStoreType::REDIS
                                                ? config.redis.endpoint
                                                : config.oplog.data_dir;
        auto store = OpLogStoreFactory::Create(
            store_type, config.cluster_id, OpLogStoreRole::WRITER,
            store_location, kDefaultOpLogPollIntervalMs, config.redis.password,
            config.redis.username, config.redis.db_index,
            config.oplog.async_queue_max_entries,
            config.oplog.async_queue_overflow_mode,
            config.oplog.best_effort_max_retries,
            config.oplog.async_write_batch_size);
        if (!store) {
            LOG(ERROR) << "P2PMasterService: failed to initialize OpLogStore"
                       << ", type=" << config.oplog.store_type
                       << ", location=" << store_location
                       << ", cluster_id=" << config.cluster_id;
            throw std::runtime_error(
                "failed to initialize OpLogStore while oplog is enabled: "
                "type=" +
                config.oplog.store_type + ", location=" + store_location +
                ", cluster_id=" + config.cluster_id);
        }

        oplog_manager_ = std::make_unique<OpLogManager>();
        oplog_manager_->SetOpLogStore(
            std::shared_ptr<OpLogStore>(std::move(store)));
    }

    P2PMasterMetricManager::instance();
    client_manager_ = std::make_shared<P2PClientManager>(
        config.client_lifecycle.live_ttl_seconds,
        config.client_lifecycle.crashed_ttl_seconds, view_version);
    InitializeClientManager();
    // TODO: The monitor starts before promotion
    // restore and RPC readiness, so a slow restore can expire restored clients.
    // Coordinate heartbeat monitoring and timeout baselines with HA readiness.
    client_manager_->Start();
}

void P2PMasterService::InitializeClientManager() {
    client_manager_->SetSegmentRemovalCallback(
        [this](const P2PRouteLocation& location) {
            OnSegmentRemoved(location);
        });
    client_manager_->SetClientCrashedCallback([this](const UUID& client_id) {
        auto* manager = GetOpLogManager();
        if (!manager) return;

        UnregisterClientPayload payload;
        payload.client_id = client_id;
        // Only enqueue here: failed admission must not prevent local
        // cleanup. Admitted entries use the existing required-entry retry
        // policy.
        auto result = manager->AppendAndPersist(OpType_UNREGISTER_CLIENT, "",
                                                SerializeP2PPayload(payload),
                                                /*sync=*/false);
        if (!result) {
            LOG_EVERY_N(WARNING, 100)
                << "P2P client crash: failed to enqueue unregister oplog; "
                   "continuing local cleanup without retry"
                << ", client_id=" << client_id
                << ", error=" << toString(result.error());
        }
    });
}

std::optional<P2PRouteEntry> P2PMasterService::GetRouteSnapshot(
    std::string_view key) const {
    const auto& shard = route_shards_[GetRouteShardIndex(key)];
    SharedMutexLocker lock(&shard.mutex, shared_lock);
    return shard.table.GetRoute(key);
}

std::vector<std::string> P2PMasterService::ListRouteKeys() const {
    std::vector<std::string> keys;
    for (const auto& shard : route_shards_) {
        SharedMutexLocker lock(&shard.mutex, shared_lock);
        auto shard_keys = shard.table.ListRouteKeys();
        std::move(shard_keys.begin(), shard_keys.end(),
                  std::back_inserter(keys));
    }
    return keys;
}

auto P2PMasterService::Heartbeat(const P2PHeartbeatRequest& req)
    -> tl::expected<P2PHeartbeatResponse, ErrorCode> {
    return client_manager_->Heartbeat(req);
}

auto P2PMasterService::QueryClientStatus(const UUID& client_id)
    -> tl::expected<P2PClientStatus, ErrorCode> {
    return client_manager_->QueryClientStatus(client_id);
}

auto P2PMasterService::ExistKey(std::string_view key)
    -> tl::expected<bool, ErrorCode> {
    const auto& shard = route_shards_[GetRouteShardIndex(key)];
    SharedMutexLocker lock(&shard.mutex, shared_lock);
    return shard.table.RouteExists(key);
}

std::vector<tl::expected<bool, ErrorCode>> P2PMasterService::BatchExistKey(
    const std::vector<std::string_view>& keys) {
    std::vector<tl::expected<bool, ErrorCode>> results;
    results.reserve(keys.size());
    for (const auto& key : keys) {
        results.emplace_back(ExistKey(key));
    }
    return results;
}

tl::expected<void, ErrorCode> P2PMasterService::SetKvcsEnabled(bool enabled) {
    if (enabled && kvcs_index_max_bytes_ == 0) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    SharedMutexLocker lock(&kvcs_index_mutex_);
    kvcs_enabled_ = enabled;
    return {};
}

std::vector<tl::expected<void, ErrorCode>>
P2PMasterService::RegisterKvcsObjects(
    const std::vector<P2PKvcsRegistration>& objects) {
    SharedMutexLocker lock(&kvcs_index_mutex_);
    // Check at publication under the same lock as the runtime toggle.
    if (!kvcs_enabled_) {
        return {objects.size(),
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE)};
    }

    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(objects.size());
    KvcsScanList pending;
    for (const auto& [key, layout] : objects) {
        if (key.empty() || layout.chunk_size == 0 ||
            layout.chunk_size > layout.object_size ||
            IsZeroUUID(layout.generation)) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        auto existing = kvcs_index_.find(key);
        if (existing != kvcs_index_.end()) {
            if (existing->second->layout == layout) {
                results.emplace_back();
            } else {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
            }
            continue;
        }
        const auto remaining = kvcs_index_max_bytes_ - kvcs_index_bytes_;
        if (remaining < sizeof(layout) ||
            key.size() > remaining - sizeof(layout)) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW));
            continue;
        }
        // Publish the scan node only after the map has allocated its entry.
        pending.push_back({std::string(key), layout});
        kvcs_index_.emplace(std::string_view(pending.front().key),
                            pending.begin());
        kvcs_scan_order_.splice(kvcs_scan_order_.end(), pending);
        kvcs_index_bytes_ += key.size() + sizeof(layout);
        results.emplace_back();
    }
    return results;
}

std::vector<tl::expected<P2PKvcsLayout, ErrorCode>>
P2PMasterService::BatchGetKvcsLayout(
    const std::vector<std::string_view>& keys) const {
    SharedMutexLocker lock(&kvcs_index_mutex_, shared_lock);
    if (!kvcs_enabled_) {
        return {keys.size(),
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE)};
    }

    std::vector<tl::expected<P2PKvcsLayout, ErrorCode>> results;
    results.reserve(keys.size());
    for (const auto key : keys) {
        const auto it = kvcs_index_.find(key);
        if (it != kvcs_index_.end()) {
            results.emplace_back(it->second->layout);
        } else {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
        }
    }
    return results;
}

std::vector<tl::expected<uint64_t, ErrorCode>>
P2PMasterService::BatchQueryMetadata(const P2PBatchQueryMetadataRequest& req) {
    const bool query_exists = req.query == P2PMetadataQuery::EXISTS;
    if (!query_exists && req.query != P2PMetadataQuery::OBJECT_SIZE) {
        return std::vector<tl::expected<uint64_t, ErrorCode>>(
            req.keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::vector<tl::expected<uint64_t, ErrorCode>> results;
    results.reserve(req.keys.size());
    for (const auto key : req.keys) {
        if (query_exists) {
            auto exists = ExistKey(key);
            if (!exists) {
                results.emplace_back(tl::make_unexpected(exists.error()));
            } else {
                results.emplace_back(*exists);
            }
        } else {
            auto routes = GetReadRoute(key);
            if (routes) {
                results.emplace_back(routes->front().object_size);
            } else {
                results.emplace_back(tl::make_unexpected(routes.error()));
            }
        }
    }

    if (kvcs_index_max_bytes_ == 0) {
        return results;
    }
    const auto is_miss = [query_exists](const auto& result) {
        return query_exists
                   ? result && *result == 0
                   : !result && result.error() == ErrorCode::OBJECT_NOT_FOUND;
    };
    auto miss = std::find_if(results.begin(), results.end(), is_miss);
    if (miss == results.end()) {
        return results;
    }
    // No ordinary route lock is held while checking the cold index.
    SharedMutexLocker lock(&kvcs_index_mutex_, shared_lock);
    if (kvcs_enabled_) {
        for (; miss != results.end(); ++miss) {
            if (!is_miss(*miss)) {
                continue;
            }
            const auto it = kvcs_index_.find(req.keys[miss - results.begin()]);
            if (it != kvcs_index_.end()) {
                *miss =
                    query_exists ? uint64_t{1} : it->second->layout.object_size;
            }
        }
    }
    return results;
}

tl::expected<std::vector<P2PKvcsProbeItem>, ErrorCode>
P2PMasterService::PullKvcsProbeBatch() {
    SharedMutexLocker lock(&kvcs_index_mutex_);
    if (!kvcs_enabled_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    std::vector<P2PKvcsProbeItem> batch;
    if (kvcs_scan_order_.empty()) {
        return batch;
    }
    batch.reserve(
        std::min<size_t>(kvcs_probe_batch_size_, kvcs_scan_order_.size()));
    const auto end = kvcs_scan_order_.end();
    const bool new_round = kvcs_probe_next_ == end;
    auto next = new_round ? kvcs_scan_order_.begin() : kvcs_probe_next_;
    const auto last = new_round ? std::prev(end) : kvcs_probe_last_;
    while (next != end && batch.size() < kvcs_probe_batch_size_) {
        batch.push_back(*next);
        next = next == last ? end : std::next(next);
    }
    // Assignment, not SDK completion, advances the scan. Never wrap within a
    // batch: even a lost reply does not cause reassignment within this round.
    kvcs_probe_next_ = next;
    kvcs_probe_last_ = next == end ? end : last;
    if (new_round) {
        ++kvcs_probe_round_;
    }
    return batch;
}

tl::expected<uint64_t, ErrorCode> P2PMasterService::ReportKvcsProbeMissing(
    const std::vector<P2PKvcsProbeMissing>& missing) {
    SharedMutexLocker lock(&kvcs_index_mutex_);
    if (!kvcs_enabled_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (missing.size() > P2PMasterConfig::kMaxKvcsProbeBatchSize) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    uint64_t removed = 0;
    for (const auto& [key, generation] : missing) {
        const auto it = kvcs_index_.find(key);
        if (it == kvcs_index_.end() ||
            it->second->layout.generation != generation) {
            continue;
        }
        const auto node = it->second;
        if (node == kvcs_probe_next_ && node == kvcs_probe_last_) {
            kvcs_probe_next_ = kvcs_probe_last_ = kvcs_scan_order_.end();
        } else if (node == kvcs_probe_next_) {
            ++kvcs_probe_next_;
        } else if (node == kvcs_probe_last_) {
            --kvcs_probe_last_;
        }
        kvcs_index_bytes_ -= node->key.size() + sizeof(node->layout);
        kvcs_index_.erase(it);
        kvcs_scan_order_.erase(node);
        ++removed;
    }
    return removed;
}

auto P2PMasterService::GetAllKeys()
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    return ListRouteKeys();
}

auto P2PMasterService::GetAllSegments()
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    auto result = client_manager_->GetAllSegments();
    if (!result.has_value()) {
        LOG(ERROR) << "fail to get all segments"
                   << ", ret=" << result.error();
    }
    return result;
}

auto P2PMasterService::GetClientSegments(const UUID& client_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    auto result = client_manager_->GetClientSegments(client_id);
    if (!result.has_value()) {
        LOG(ERROR) << "fail to get client segments"
                   << ", client_id=" << client_id << ", ret=" << result.error();
    }
    return result;
}

auto P2PMasterService::QuerySegments(const std::string& segment)
    -> tl::expected<std::pair<size_t, size_t>, ErrorCode> {
    auto result = client_manager_->QuerySegments(segment);
    if (!result.has_value()) {
        LOG(ERROR) << "fail to query segment"
                   << ", segment=" << segment << ", ret=" << result.error();
    }
    return result;
}

auto P2PMasterService::QueryIp(const UUID& client_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    auto client = client_manager_->GetClient(client_id);
    if (!client) {
        LOG(WARNING) << "QueryIp: client not found, client_id=" << client_id;
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    if (!client->IsReady()) {
        LOG(WARNING) << "QueryIp: client is not ready, client_id=" << client_id;
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    auto result = client->QueryIp();
    if (!result.has_value()) {
        LOG(ERROR) << "fail to query ip"
                   << ", client_id=" << client_id << ", ret=" << result.error();
    }
    return result;
}

auto P2PMasterService::BatchQueryIp(const std::vector<UUID>& client_ids)
    -> tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode> {
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>
        results;
    results.reserve(client_ids.size());
    for (const auto& client_id : client_ids) {
        auto ip_result = QueryIp(client_id);
        if (ip_result.has_value()) {
            results.emplace(client_id, std::move(ip_result.value()));
        } else {
            LOG(WARNING) << "fail to query ip"
                         << ", client_id=" << client_id
                         << ", ret=" << ip_result.error();
        }
    }
    return results;
}

auto P2PMasterService::GetKeyClients(std::string_view key)
    -> tl::expected<std::vector<P2PClientInfo>, ErrorCode> {
    if (key.empty()) {
        LOG(ERROR) << "GetKeyClients: empty key";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto route = GetRouteSnapshot(key);
    if (!route) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    const auto owners = CollectRouteOwnerClients(*route);
    std::vector<P2PClientInfo> result;
    result.reserve(owners.size());
    for (const auto& client_id : owners) {
        auto client = client_manager_->GetClient(client_id);
        if (!client) {
            LOG(ERROR) << "GetKeyClients: route references missing client"
                       << ", key=" << key << ", client_id=" << client_id;
            return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
        }
        result.push_back(
            {client_id, client->get_ip_address(), client->get_rpc_port()});
    }
    return result;
}

auto P2PMasterService::ListClients()
    -> tl::expected<std::vector<P2PClientInfo>, ErrorCode> {
    const auto clients = client_manager_->GetAllClients();
    std::vector<P2PClientInfo> result;
    result.reserve(clients.size());
    for (const auto& client : clients) {
        result.push_back({client->get_client_id(), client->get_ip_address(),
                          client->get_rpc_port()});
    }
    return result;
}

auto P2PMasterService::GetReadRouteByRegex(std::string_view regex_pattern)
    -> tl::expected<
        std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
        ErrorCode> {
    std::regex pattern;

    try {
        pattern =
            std::regex(std::string(regex_pattern), std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_map<std::string, std::vector<P2PRouteDescriptor>> results;
    for (const auto& shard : route_shards_) {
        std::vector<std::string> keys;
        {
            SharedMutexLocker lock(&shard.mutex, shared_lock);
            keys = shard.table.ListRouteKeys();
        }
        // Keep owning keys only for this shard; regex evaluation stays
        // unlocked.
        for (const auto& key : keys) {
            if (!std::regex_search(key, pattern)) {
                continue;
            }
            auto route = GetRouteSnapshot(key);
            if (!route.has_value()) {
                VLOG(1) << "Route was removed during regex query"
                        << ", key=" << key;
                continue;
            }
            std::vector<P2PRouteDescriptor> descriptors;
            descriptors.reserve(route->locations.size());
            for (const auto& location : route->locations) {
                auto descriptor =
                    BuildRouteDescriptor(location, route->object_size);
                if (descriptor.has_value()) {
                    descriptors.push_back(std::move(*descriptor));
                }
            }
            if (descriptors.empty()) {
                LOG(WARNING)
                    << "key=" << key
                    << " matched by regex, but has no available routes.";
                continue;
            }
            results.emplace(key, std::move(descriptors));
        }
    }
    return results;
}

auto P2PMasterService::GetReadRoute(std::string_view key,
                                    const P2PReadRouteConfig& config)
    -> tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode> {
    auto route = GetRouteSnapshot(key);
    if (!route.has_value()) {
        VLOG(1) << "GetReadRoute failed: key not found"
                << ", key=" << key;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto descriptors = FilterRoutes(config, *route);
    if (descriptors.empty()) {
        LOG(WARNING) << "key=" << key << ", error=route_not_ready";
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    return descriptors;
}

auto P2PMasterService::Remove(std::string_view key)
    -> tl::expected<void, ErrorCode> {
    auto& shard = route_shards_[GetRouteShardIndex(key)];
    SharedMutexLocker lock(&shard.mutex);
    if (!shard.table.RemoveKey(key)) {
        LOG(WARNING) << "Remove route failed: key not found"
                     << ", key=" << key;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    P2PMasterMetricManager::instance().dec_key_count(1);
    return {};
}

auto P2PMasterService::RemoveByRegex(std::string_view regex_pattern)
    -> tl::expected<long, ErrorCode> {
    std::regex pattern;

    try {
        pattern = std::regex(regex_pattern.begin(), regex_pattern.end(),
                             std::regex::ECMAScript);
    } catch (const std::regex_error& error) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << error.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    long removed_count = 0;
    for (auto& shard : route_shards_) {
        std::vector<std::string> keys;
        {
            SharedMutexLocker lock(&shard.mutex, shared_lock);
            keys = shard.table.ListRouteKeys();
        }
        for (const auto& key : keys) {
            if (!std::regex_search(key, pattern)) {
                continue;
            }
            SharedMutexLocker lock(&shard.mutex);
            if (!shard.table.RemoveKey(key)) {
                VLOG(1) << "Route was removed during regex deletion"
                        << ", key=" << key;
                continue;
            }
            VLOG(1) << "key=" << key << " matched by regex. Removing.";
            ++removed_count;
        }
    }

    if (removed_count > 0) {
        P2PMasterMetricManager::instance().dec_key_count(removed_count);
    }
    VLOG(1) << "action=remove_by_regex, pattern=" << regex_pattern
            << ", removed_count=" << removed_count;
    return removed_count;
}

long P2PMasterService::RemoveAll() {
    size_t removed = 0;
    for (auto& shard : route_shards_) {
        SharedMutexLocker lock(&shard.mutex);
        removed += shard.table.Clear();
    }
    if (removed > 0) {
        P2PMasterMetricManager::instance().dec_key_count(removed);
    }
    VLOG(1) << "action=remove_all_objects"
            << ", removed_count=" << removed;
    return static_cast<long>(removed);
}

size_t P2PMasterService::GetKeyCount() const {
    size_t count = 0;
    for (const auto& shard : route_shards_) {
        SharedMutexLocker lock(&shard.mutex, shared_lock);
        count += shard.table.GetRouteKeyCount();
    }
    return count;
}

void P2PMasterService::OnSegmentRemoved(const P2PRouteLocation& location) {
    size_t removed_key_count = 0;
    for (auto& shard : route_shards_) {
        SharedMutexLocker lock(&shard.mutex);
        auto cleanup = shard.table.RemoveLocation(location);
        removed_key_count += cleanup.removed_key_count;
    }
    if (removed_key_count > 0) {
        P2PMasterMetricManager::instance().dec_key_count(removed_key_count);
    }
}

ErrorCode P2PMasterService::RecordOplog(OpType type, const std::string& key,
                                        const std::string& payload) {
    auto* manager = GetOpLogManager();
    if (manager == nullptr) {
        return ErrorCode::OK;
    }

    auto result = manager->AppendAndPersist(
        type, key, payload, /*sync=*/!enable_async_oplog_write_);
    if (!result.has_value()) {
        LOG(ERROR) << "P2PMasterService: failed to persist oplog"
                   << ", op_type=" << static_cast<int>(type) << ", key=" << key
                   << ", error=" << toString(result.error());
        return result.error();
    }
    return ErrorCode::OK;
}

uint64_t P2PMasterService::GetLatestOpLogSequenceId() const {
    auto* manager = GetOpLogManager();
    return manager ? manager->GetLastSequenceId() : 0;
}

tl::expected<uint64_t, ErrorCode> P2PMasterService::ReadLatestOpLogSequenceId()
    const {
    auto* manager = GetOpLogManager();
    if (manager == nullptr) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return manager->ReadLatestOpLogSequenceId();
}

tl::expected<uint64_t, ErrorCode>
P2PMasterService::GetLocalCommittedOpLogSequenceId() const {
    auto* manager = GetOpLogManager();
    if (manager == nullptr) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return manager->GetLocalCommittedSequenceId();
}

std::vector<std::string> P2PMasterService::ListSnapshotObjectKeys() const {
    return ListRouteKeys();
}

std::vector<UUID> P2PMasterService::ListSnapshotClientIds() const {
    auto clients = client_manager_->GetAllClients();
    std::vector<UUID> ids;
    ids.reserve(clients.size());
    for (const auto& client : clients) {
        ids.push_back(client->get_client_id());
    }
    return ids;
}

std::optional<P2PStandbyRouteEntry> P2PMasterService::GetSnapshotObjectMetadata(
    const std::string& key) const {
    auto route = GetRouteSnapshot(key);
    if (!route) {
        return std::nullopt;
    }

    P2PStandbyRouteEntry snapshot_route;
    snapshot_route.object_size = route->object_size;
    snapshot_route.locations = std::move(route->locations);
    snapshot_route.last_sequence_id = GetLatestOpLogSequenceId();
    return snapshot_route;
}

std::optional<P2PStandbyClientInfo> P2PMasterService::GetSnapshotClientInfo(
    const UUID& client_id) const {
    auto client = client_manager_->GetClient(client_id);
    if (!client) {
        return std::nullopt;
    }
    auto segments = client->GetSegments();
    if (!segments.has_value()) {
        LOG(WARNING) << "P2PMasterService: failed to list client segments "
                        "for snapshot"
                     << ", client_id=" << client_id
                     << ", error=" << toString(segments.error());
        return std::nullopt;
    }

    P2PStandbyClientInfo info;
    info.client_id = client_id;
    info.ip_address = client->get_ip_address();
    info.rpc_port = client->get_rpc_port();
    info.segments = std::move(segments.value());
    return info;
}

P2PStandbyMetadataStore::ExportedMetadata
P2PMasterService::ExportMetadataForStandby() const {
    P2PStandbyMetadataStore::ExportedMetadata exported;

    const auto client_ids = ListSnapshotClientIds();
    exported.clients.reserve(client_ids.size());
    for (const auto& client_id : client_ids) {
        auto info = GetSnapshotClientInfo(client_id);
        if (!info.has_value()) {
            LOG(WARNING) << "P2PMasterService: skip client while exporting "
                            "standby handoff"
                         << ", client_id=" << client_id;
            continue;
        }
        exported.clients.emplace(client_id, std::move(info.value()));
    }

    const auto object_keys = ListSnapshotObjectKeys();
    exported.routes.reserve(object_keys.size());
    for (const auto& key : object_keys) {
        auto route = GetSnapshotObjectMetadata(key);
        if (!route.has_value()) {
            VLOG(2) << "P2PMasterService: skip route while exporting standby "
                       "handoff"
                    << ", key=" << key;
            continue;
        }
        exported.routes.emplace(key, std::move(route.value()));
    }

    LOG(INFO) << "P2PMasterService: exported standby handoff metadata"
              << ", routes=" << exported.routes.size()
              << ", clients=" << exported.clients.size()
              << ", last_sequence_id=" << GetLatestOpLogSequenceId();
    return exported;
}

tl::expected<P2PStandbyMetadataStore::ExportedMetadata, ErrorCode>
P2PMasterService::ExportLocalCommittedMetadataForStandby(
    uint64_t local_committed_sequence_id) const {
    auto* manager = GetOpLogManager();
    if (manager == nullptr) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto entries =
        manager->GetBufferedEntriesAfter(local_committed_sequence_id);
    if (!entries.has_value()) {
        return tl::make_unexpected(entries.error());
    }

    P2PStandbyMetadataStore rollback_store;
    rollback_store.RestoreMetadata(ExportMetadataForStandby());
    size_t rolled_back_entries = 0;
    for (auto it = entries->rbegin(); it != entries->rend(); ++it) {
        const auto& entry = *it;
        if (entry.op_type == OpType_PUBLISH_ROUTE) {
            PublishRoutePayload payload;
            if (!DeserializeP2PPayload(entry.payload, payload)) {
                LOG(ERROR) << "P2PMasterService: failed to rollback "
                              "uncommitted PUBLISH_ROUTE"
                           << ", sequence_id=" << entry.sequence_id;
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            rollback_store.WithdrawRoute(
                payload.object_key, {payload.client_id, payload.segment_id});
            ++rolled_back_entries;
        } else if (entry.op_type == OpType_REGISTER_CLIENT) {
            RegisterClientPayload payload;
            if (!DeserializeP2PPayload(entry.payload, payload)) {
                LOG(ERROR) << "P2PMasterService: failed to rollback "
                              "uncommitted REGISTER_CLIENT"
                           << ", sequence_id=" << entry.sequence_id;
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            rollback_store.UnregisterClient(payload.client_id);
            ++rolled_back_entries;
        } else if (entry.op_type == OpType_MOUNT_SEGMENT) {
            MountSegmentPayload payload;
            if (!DeserializeP2PPayload(entry.payload, payload)) {
                LOG(ERROR) << "P2PMasterService: failed to rollback "
                              "uncommitted MOUNT_SEGMENT"
                           << ", sequence_id=" << entry.sequence_id;
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            rollback_store.UnmountSegment(
                {payload.client_id, payload.segment.id});
            ++rolled_back_entries;
        } else {
            // Delete-like P2P OpLog entries do not carry pre-image metadata,
            // so exporting a guessed rollback state is unsafe. Fall back to the
            // regular snapshot path instead.
            LOG(WARNING) << "P2PMasterService: cannot rollback uncommitted "
                            "P2P OpLog entry for standby handoff"
                         << ", sequence_id=" << entry.sequence_id
                         << ", op_type=" << static_cast<int>(entry.op_type)
                         << ", local_committed_sequence_id="
                         << local_committed_sequence_id;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    auto exported = rollback_store.ExportMetadata();
    for (auto& [key, route] : exported.routes) {
        if (route.last_sequence_id > local_committed_sequence_id) {
            route.last_sequence_id = local_committed_sequence_id;
        }
    }

    LOG(INFO) << "P2PMasterService: exported local-committed standby handoff "
                 "metadata"
              << ", local_committed_sequence_id=" << local_committed_sequence_id
              << ", rolled_back_entries=" << rolled_back_entries
              << ", clients=" << exported.clients.size()
              << ", routes=" << exported.routes.size();
    return exported;
}

auto P2PMasterService::RegisterClient(const P2PRegisterClientRequest& req)
    -> tl::expected<ViewVersionId, ErrorCode> {
    if (req.ip_address.empty() || req.rpc_port == 0) {
        LOG(ERROR) << "RegisterClient(P2P): missing endpoint"
                   << ", client_id=" << req.client_id;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto reconcile_segments = [&]() -> tl::expected<ViewVersionId, ErrorCode> {
        // Re-register all reported tiers without replacing the existing client
        // or its routes. MountSegment is idempotent and persists each mount,
        // including retries after an earlier OpLog write failed.
        for (const auto& segment : req.segments) {
            auto mounted = MountSegment(segment, req.client_id);
            if (!mounted.has_value()) {
                return tl::make_unexpected(mounted.error());
            }
        }
        LOG(INFO) << "RegisterClient(P2P): client already registered, "
                     "treating as idempotent re-register"
                  << ", client_id=" << req.client_id
                  << ", view_version=" << view_version_;
        return view_version_;
    };

    // TODO: Registration mutates memory before
    // recording OpLog. If persistence fails, this retry path reports success
    // without retrying the missing registration log. Coordinate registration
    // completion and retry semantics in the heartbeat/HA redesign.
    if (client_manager_->GetClient(req.client_id)) {
        return reconcile_segments();
    }

    auto result = client_manager_->RegisterClient(req);
    if (!result.has_value()) {
        if (result.error() == ErrorCode::CLIENT_ALREADY_EXISTS &&
            client_manager_->GetClient(req.client_id)) {
            return reconcile_segments();
        }
        LOG(ERROR) << "RegisterClient(P2P): failed"
                   << ", client_id=" << req.client_id
                   << ", error=" << result.error();
        return result;
    }

    RegisterClientPayload payload;
    payload.client_id = req.client_id;
    payload.ip_address = req.ip_address;
    payload.rpc_port = req.rpc_port;
    payload.segments = req.segments;
    auto err =
        RecordOplog(OpType_REGISTER_CLIENT, "", SerializeP2PPayload(payload));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "RegisterClient(P2P): failed to record oplog"
                   << ", client_id=" << req.client_id
                   << ", error=" << toString(err);
        return tl::make_unexpected(err);
    }
    return result;
}

auto P2PMasterService::UnregisterClient(const UUID& client_id)
    -> tl::expected<ViewVersionId, ErrorCode> {
    auto result = client_manager_->UnregisterClient(client_id);
    if (!result.has_value()) {
        LOG(ERROR) << "UnregisterClient(P2P): failed"
                   << ", client_id=" << client_id
                   << ", error=" << result.error();
        return result;
    }

    UnregisterClientPayload payload;
    payload.client_id = client_id;
    auto err =
        RecordOplog(OpType_UNREGISTER_CLIENT, "", SerializeP2PPayload(payload));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "UnregisterClient(P2P): failed to record oplog"
                   << ", client_id=" << client_id
                   << ", error=" << toString(err);
        return tl::make_unexpected(err);
    }
    return result;
}

auto P2PMasterService::MountSegment(const P2PSegment& segment,
                                    const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    auto client = client_manager_->GetClient(client_id);
    if (!client) {
        LOG(ERROR) << "MountSegment: client not found"
                   << ", client_id=" << client_id;
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    auto result = client->MountSegment(segment);
    if (!result.has_value()) {
        LOG(ERROR) << "MountSegment(P2P): failed"
                   << ", client_id=" << client_id
                   << ", segment_id=" << segment.id
                   << ", segment_name=" << segment.name
                   << ", error=" << result.error();
        return result;
    }

    MountSegmentPayload payload;
    payload.client_id = client_id;
    payload.segment = segment;
    auto err =
        RecordOplog(OpType_MOUNT_SEGMENT, "", SerializeP2PPayload(payload));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "MountSegment(P2P): failed to record oplog"
                   << ", client_id=" << client_id
                   << ", segment_id=" << segment.id
                   << ", segment_name=" << segment.name
                   << ", error=" << toString(err);
        return tl::make_unexpected(err);
    }
    return {};
}

auto P2PMasterService::UnmountSegment(const UUID& segment_id,
                                      const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    auto client = client_manager_->GetClient(client_id);
    if (!client) {
        LOG(ERROR) << "UnmountSegment: client not found"
                   << ", client_id=" << client_id;
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    auto result = client->UnmountSegment(segment_id);
    if (!result.has_value()) {
        LOG(ERROR) << "UnmountSegment(P2P): failed"
                   << ", client_id=" << client_id
                   << ", segment_id=" << segment_id
                   << ", error=" << result.error();
        return result;
    }

    UnmountSegmentPayload payload;
    payload.segment_id = segment_id;
    payload.client_id = client_id;
    auto err =
        RecordOplog(OpType_UNMOUNT_SEGMENT, "", SerializeP2PPayload(payload));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "UnmountSegment(P2P): failed to record oplog"
                   << ", client_id=" << client_id
                   << ", segment_id=" << segment_id
                   << ", error=" << toString(err);
        return tl::make_unexpected(err);
    }
    return {};
}

P2PMasterService::OwnerClientSet P2PMasterService::CollectRouteOwnerClients(
    const P2PRouteEntry& route) {
    OwnerClientSet clients;
    for (const auto& location : route.locations) {
        clients.insert(location.client_id);
    }
    return clients;
}

auto P2PMasterService::BuildRouteDescriptor(const P2PRouteLocation& location,
                                            uint64_t object_size) const
    -> tl::expected<P2PRouteDescriptor, ErrorCode> {
    auto client = client_manager_->GetClient(location.client_id);
    if (!client) {
        LOG(WARNING) << "Route references a missing client"
                     << ", client_id=" << location.client_id
                     << ", segment_id=" << location.segment_id;
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    if (!client->IsReady()) {
        VLOG(1) << "Route references a client that is not ready"
                << ", client_id=" << location.client_id;
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    auto segment = client->CheckSegmentAvailable(location.segment_id);
    if (!segment.has_value()) {
        LOG(WARNING) << "Route references an unavailable segment"
                     << ", client_id=" << location.client_id
                     << ", segment_id=" << location.segment_id
                     << ", error=" << toString(segment.error());
        return tl::make_unexpected(segment.error());
    }

    return P2PRouteDescriptor{
        .client_id = location.client_id,
        .segment_id = location.segment_id,
        .ip_address = client->get_ip_address(),
        .rpc_port = client->get_rpc_port(),
        .object_size = object_size,
    };
}

std::vector<P2PRouteDescriptor> P2PMasterService::FilterRoutes(
    const P2PReadRouteConfig& config, const P2PRouteEntry& route) const {
    // Candidates are kept at client granularity.
    std::vector<std::pair<int, P2PRouteDescriptor>> candidates;
    std::unordered_map<UUID, size_t, boost::hash<UUID>> best_by_client;

    // 1. Filter qualified routes.
    for (const auto& location : route.locations) {
        auto client = client_manager_->GetClient(location.client_id);
        if (!client || !client->is_health() || !client->IsReady()) {
            // Keep stored metadata, but do not expose unavailable endpoints.
            continue;
        }
        auto segment_result = client->QuerySegment(location.segment_id);
        if (!segment_result.has_value()) {
            LOG(WARNING) << "Skipping route with unavailable segment"
                         << ", client_id=" << location.client_id
                         << ", segment_id=" << location.segment_id
                         << ", error=" << toString(segment_result.error());
            continue;
        }
        const auto& segment = segment_result.value();

        // 1.1 Exclude routes whose segment contains a filtered tag.
        bool excluded_by_tag = false;
        const auto& p2p_tags = segment.tags;
        for (const auto& tag : config.tag_filters) {
            if (std::find(p2p_tags.begin(), p2p_tags.end(), tag) !=
                p2p_tags.end()) {
                excluded_by_tag = true;
                break;
            }
        }
        if (excluded_by_tag) continue;

        // 1.2 Filter by segment priority.
        if (segment.priority < config.priority_limit) {
            continue;
        }

        // 1.3 client-granularity: keep the highest-priority client.
        P2PRouteDescriptor descriptor{
            .client_id = location.client_id,
            .segment_id = location.segment_id,
            .ip_address = client->get_ip_address(),
            .rpc_port = client->get_rpc_port(),
            .object_size = route.object_size,
        };
        auto it = best_by_client.find(location.client_id);
        if (it == best_by_client.end()) {
            best_by_client[location.client_id] = candidates.size();
            candidates.emplace_back(segment.priority, std::move(descriptor));
        } else if (segment.priority > candidates[it->second].first) {
            candidates[it->second] =
                std::make_pair(segment.priority, std::move(descriptor));
        }
    }  // for over

    if (config.max_candidates == P2PReadRouteConfig::RETURN_ALL_CANDIDATES ||
        config.max_candidates >= candidates.size() || candidates.empty()) {
        // return all candidates
        std::vector<P2PRouteDescriptor> result;
        result.reserve(candidates.size());
        for (auto& candidate : candidates) {
            result.push_back(std::move(candidate.second));
        }
        return result;
    }

    // 2. Choose the highest-priority candidates when a limit is configured.
    std::sort(candidates.begin(), candidates.end(),
              [](const auto& a, const auto& b) { return a.first > b.first; });

    std::vector<P2PRouteDescriptor> result;
    result.reserve(config.max_candidates);
    for (size_t i = 0; i < config.max_candidates; ++i) {
        result.push_back(std::move(candidates[i].second));
    }
    return result;
}

auto P2PMasterService::GetWriteRoute(const P2PGetWriteRouteRequest& req)
    -> tl::expected<std::vector<P2PWriteCandidate>, ErrorCode> {
    auto response = SelectWriteRoutes({&req.key, 1}, {&req.object_size, 1},
                                      req.client_id, req.config);
    if (response.error_codes.front() != ErrorCode::OK) {
        LOG(ERROR) << "GetWriteRoute(P2P): failed to select write routes"
                   << ", client_id=" << req.client_id
                   << ", config=" << req.config;
        return tl::make_unexpected(response.error_codes.front());
    }
    return std::move(response.responses.front());
}

auto P2PMasterService::BatchGetWriteRoute(
    const P2PBatchGetWriteRouteRequest& req) -> P2PBatchGetWriteRouteResponse {
    return SelectWriteRoutes(req.keys, req.object_sizes, req.client_id,
                             req.config);
}

P2PBatchGetWriteRouteResponse P2PMasterService::SelectWriteRoutes(
    std::span<const std::string_view> keys,
    std::span<const uint64_t> object_sizes, const UUID& requester_id,
    const P2PWriteRouteConfig& config) const {
    P2PBatchGetWriteRouteResponse response;
    response.responses.resize(keys.size());
    response.error_codes.resize(keys.size(), ErrorCode::OK);

    if (keys.size() != object_sizes.size()) {
        LOG(ERROR)
            << "BatchGetWriteRoute rejected inconsistent request arrays, keys="
            << keys.size() << ", sizes=" << object_sizes.size();
        std::fill(response.error_codes.begin(), response.error_codes.end(),
                  ErrorCode::INVALID_PARAMS);
        return response;
    }
    if (keys.empty()) {
        return response;
    }
    if (!config.IsValid()) {
        LOG(ERROR) << "invalid write route config: " << config;
        std::fill(response.error_codes.begin(), response.error_codes.end(),
                  ErrorCode::INVALID_PARAMS);
        return response;
    }

    std::vector<OwnerClientSet> owners(keys.size());
    std::vector<size_t> pending_keys;
    pending_keys.reserve(keys.size());
    for (size_t index = 0; index < keys.size(); ++index) {
        if (!keys[index].empty()) {
            auto route = GetRouteSnapshot(keys[index]);
            if (route) {
                owners[index] = CollectRouteOwnerClients(*route);
            }
        }
        if (max_client_per_key_ > 0 &&
            owners[index].size() >= max_client_per_key_) {
            LOG(WARNING) << "route owner client num exceeded"
                         << ", key=" << keys[index]
                         << ", client_id=" << requester_id
                         << ", current=" << owners[index].size()
                         << ", max=" << max_client_per_key_;
            response.error_codes[index] = ErrorCode::REPLICA_NUM_EXCEEDED;
            continue;
        }
        pending_keys.push_back(index);
    }

    auto clients = client_manager_->GetClientSnapshot(config.strategy);
    if (!clients) {
        LOG(ERROR) << "fail to enumerate write route clients"
                   << ", client_id=" << requester_id
                   << ", ret=" << toString(clients.error());
        std::fill(response.error_codes.begin(), response.error_codes.end(),
                  clients.error());
        return response;
    }

    const bool can_early_stop =
        config.early_return &&
        config.max_candidates != P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    const double remote_weight = std::clamp(config.remote_weight, 0.0, 1.0);
    for (const auto& client : *clients) {
        if (pending_keys.empty()) {
            break;
        }
        const UUID client_id = client->get_client_id();
        if (!client->IsReady()) {
            continue;
        }
        const double weight =
            client_id == requester_id ? 1.0 - remote_weight : remote_weight;
        if (weight <= 0.0) {
            continue;
        }
        auto candidate = client->GetWriteRouteCandidate(config);
        if (!candidate) {
            continue;
        }
        candidate->score *= weight;

        // Each client is scored once. Satisfied keys leave the pending set;
        // Full-ranking/RETURN_ALL requests wait until every client is visited.
        std::erase_if(pending_keys, [&](size_t index) {
            if (owners[index].contains(client_id) ||
                candidate->available_capacity < object_sizes[index] ||
                !client->is_health()) {
                return false;
            }
            auto& candidates = response.responses[index];
            candidates.push_back(*candidate);
            return can_early_stop && candidates.size() >= config.max_candidates;
        });
    }

    for (size_t index = 0; index < keys.size(); ++index) {
        if (response.error_codes[index] != ErrorCode::OK) {
            LOG(ERROR) << "fail to get write route candidate"
                       << ", key=" << keys[index]
                       << ", ret=" << toString(response.error_codes[index]);
            continue;
        }
        auto& candidates = response.responses[index];
        if (candidates.empty()) {
            LOG(ERROR) << "no candidate found for key: " << keys[index]
                       << ", client_id: " << requester_id
                       << ", size: " << object_sizes[index];
            response.error_codes[index] = ErrorCode::NO_AVAILABLE_CANDIDATE;
            continue;
        }
        if (config.strategy != P2PClientSelectionStrategy::RANDOM) {
            std::sort(candidates.begin(), candidates.end(),
                      [](const auto& a, const auto& b) {
                          return std::tie(b.score, b.available_capacity) <
                                 std::tie(a.score, a.available_capacity);
                      });
        }
        if (config.max_candidates !=
                P2PWriteRouteConfig::RETURN_ALL_CANDIDATES &&
            candidates.size() > config.max_candidates) {
            candidates.resize(config.max_candidates);
        }
    }
    return response;
}

auto P2PMasterService::PublishRoute(const P2PPublishRouteRequest& req)
    -> tl::expected<void, ErrorCode> {
    auto client = client_manager_->GetClient(req.client_id);
    if (!client) {
        LOG(ERROR) << "client not found"
                   << ", client_id: " << req.client_id;
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    return InnerPublishRoute(req.key, req.client_id, req.segment_id,
                             req.object_size, client);
}

auto P2PMasterService::InnerPublishRoute(
    std::string_view key, const UUID& client_id, const UUID& segment_id,
    size_t size, const std::shared_ptr<P2PClientMeta>& client)
    -> tl::expected<void, ErrorCode> {
    auto& shard = route_shards_[GetRouteShardIndex(key)];
    SharedMutexLocker lock(&shard.mutex);
    return ApplyPublishLocked(shard.table, key, client_id, segment_id, size,
                              client);
}

auto P2PMasterService::ApplyPublishLocked(
    P2PRouteTable& table, std::string_view key, const UUID& client_id,
    const UUID& segment_id, size_t size,
    const std::shared_ptr<P2PClientMeta>& client)
    -> tl::expected<void, ErrorCode> {
    auto segment = client->CheckSegmentAvailable(segment_id);
    if (!segment.has_value()) {
        LOG(ERROR) << "fail to query segment"
                   << ", client_id: " << client_id
                   << ", segment_id: " << segment_id;
        return tl::make_unexpected(segment.error());
    }

    const P2PRouteLocation location{.client_id = client_id,
                                    .segment_id = segment_id};
    // PublishRoute commits the in-memory route first. OpLog is best-effort;
    // returning an OpLog error could make the client delete its local replica.
    auto mutation = table.Publish(key, size, location, max_client_per_key_);
    if (!mutation.has_value()) {
        LOG(WARNING) << "fail to publish route"
                     << ", key: " << key << ", client_id: " << client_id
                     << ", segment_id: " << segment_id;
        return tl::make_unexpected(mutation.error());
    }
    if (mutation->created_key) {
        P2PMasterMetricManager::instance().inc_key_count(1);
        P2PMasterMetricManager::instance().observe_value_size(size);
    }

    if (GetOpLogManager() != nullptr) {
        PublishRoutePayload payload;
        payload.object_key = std::string(key);
        payload.client_id = client_id;
        payload.segment_id = segment_id;
        payload.size = size;
        const auto error = RecordOplog(OpType_PUBLISH_ROUTE, payload.object_key,
                                       SerializeP2PPayload(payload));
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "PublishRoute(P2P): failed to record oplog"
                       << ", client_id=" << client_id
                       << ", segment_id=" << segment_id
                       << ", error=" << toString(error)
                       << "; keeping the in-memory route";
        }
    }
    return {};
}

auto P2PMasterService::WithdrawRoute(const P2PWithdrawRouteRequest& req)
    -> tl::expected<void, ErrorCode> {
    return InnerWithdrawRoute(req.key, req.client_id, req.segment_id);
}

auto P2PMasterService::InnerWithdrawRoute(std::string_view key,
                                          const UUID& client_id,
                                          const UUID& segment_id)
    -> tl::expected<void, ErrorCode> {
    auto& shard = route_shards_[GetRouteShardIndex(key)];
    SharedMutexLocker lock(&shard.mutex);
    return ApplyWithdrawLocked(shard.table, key, client_id, segment_id);
}

auto P2PMasterService::ApplyWithdrawLocked(P2PRouteTable& table,
                                           std::string_view key,
                                           const UUID& client_id,
                                           const UUID& segment_id)
    -> tl::expected<void, ErrorCode> {
    const P2PRouteLocation location{.client_id = client_id,
                                    .segment_id = segment_id};
    auto record_oplog = [&] {
        if (GetOpLogManager() == nullptr) {
            return ErrorCode::OK;
        }
        WithdrawRoutePayload payload;
        payload.object_key = std::string(key);
        payload.client_id = client_id;
        payload.segment_id = segment_id;
        const auto error =
            RecordOplog(OpType_WITHDRAW_ROUTE, payload.object_key,
                        SerializeP2PPayload(payload));
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "WithdrawRoute(P2P): failed to record oplog"
                       << ", client_id=" << client_id
                       << ", segment_id=" << segment_id
                       << ", error=" << toString(error);
        }
        return error;
    };
    auto mutation = table.Withdraw(key, location, record_oplog);
    if (!mutation.has_value()) {
        LOG(ERROR) << "Route changed while withdrawing after OpLog persistence"
                   << ", key=" << key << ", client_id=" << client_id
                   << ", segment_id=" << segment_id
                   << ", error=" << toString(mutation.error());
        return tl::make_unexpected(mutation.error());
    }
    if (mutation->removed_key) {
        P2PMasterMetricManager::instance().dec_key_count(1);
    }
    return {};
}

auto P2PMasterService::BatchWithdrawRoute(
    const P2PBatchWithdrawRouteRequest& req)
    -> std::vector<tl::expected<void, ErrorCode>> {
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(req.segment_ids.size());
    auto& shard = route_shards_[GetRouteShardIndex(req.key)];
    SharedMutexLocker lock(&shard.mutex);
    for (const auto& segment_id : req.segment_ids) {
        auto result = ApplyWithdrawLocked(shard.table, req.key, req.client_id,
                                          segment_id);
        if (!result.has_value()) {
            if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                // The object may have been removed by another thread.
                LOG(INFO) << "object not found when batch removing route"
                          << ", key: " << req.key
                          << ", client_id: " << req.client_id
                          << ", segment_id: " << segment_id;
                results.emplace_back();
            } else if (result.error() == ErrorCode::REPLICA_NOT_FOUND) {
                // The route may have been removed by another thread.
                LOG(INFO) << "route not found when batch removing route"
                          << ", key: " << req.key
                          << ", client_id: " << req.client_id
                          << ", segment_id: " << segment_id;
                results.emplace_back();
            } else {
                LOG(ERROR) << "failed to remove route"
                           << ", key: " << req.key
                           << ", client_id: " << req.client_id
                           << ", segment_id: " << segment_id
                           << ", error: " << toString(result.error());
                results.push_back(tl::make_unexpected(result.error()));
            }
        } else {
            results.emplace_back();
        }
    }
    return results;
}

auto P2PMasterService::BatchSyncRoutes(const P2PBatchSyncRoutesRequest& request)
    -> P2PBatchSyncRoutesResponse {
    P2PBatchSyncRoutesResponse response;
    response.publish_results.resize(request.publish_operations.size(),
                                    ErrorCode::OK);
    response.withdraw_results.resize(request.withdraw_operations.size(),
                                     ErrorCode::OK);

    auto client = client_manager_->GetClient(request.client_id);
    if (!client) {
        LOG(ERROR) << "BatchSyncRoutes: client not found"
                   << ", client_id=" << request.client_id;
        std::fill(response.publish_results.begin(),
                  response.publish_results.end(), ErrorCode::CLIENT_NOT_FOUND);
        std::fill(response.withdraw_results.begin(),
                  response.withdraw_results.end(), ErrorCode::CLIENT_NOT_FOUND);
        return response;
    }

    struct ShardBatch {
        std::vector<size_t> publish_indices;
        std::vector<size_t> withdraw_indices;
    };
    std::unordered_map<size_t, ShardBatch> batches;
    const size_t operation_count =
        request.publish_operations.size() + request.withdraw_operations.size();
    batches.reserve(std::min(operation_count, kRouteShardCount));
    for (size_t index = 0; index < request.publish_operations.size(); ++index) {
        const auto shard_index =
            GetRouteShardIndex(request.publish_operations[index].key);
        batches[shard_index].publish_indices.push_back(index);
    }
    for (size_t index = 0; index < request.withdraw_operations.size();
         ++index) {
        const auto shard_index =
            GetRouteShardIndex(request.withdraw_operations[index].key);
        batches[shard_index].withdraw_indices.push_back(index);
    }

    for (const auto& [shard_index, batch] : batches) {
        auto& shard = route_shards_[shard_index];
        SharedMutexLocker lock(&shard.mutex);
        for (size_t index : batch.publish_indices) {
            const auto& operation = request.publish_operations[index];
            auto result = ApplyPublishLocked(
                shard.table, operation.key, request.client_id,
                operation.segment_id, operation.object_size, client);
            if (!result.has_value()) {
                response.publish_results[index] = result.error();
            }
        }
        for (size_t index : batch.withdraw_indices) {
            const auto& operation = request.withdraw_operations[index];
            auto result =
                ApplyWithdrawLocked(shard.table, operation.key,
                                    request.client_id, operation.segment_id);
            if (!result.has_value() &&
                result.error() != ErrorCode::OBJECT_NOT_FOUND &&
                result.error() != ErrorCode::REPLICA_NOT_FOUND) {
                response.withdraw_results[index] = result.error();
            }
        }
    }
    return response;
}

ErrorCode P2PMasterService::RestoreFromStandbyMetadata(
    const P2PStandbyMetadataStore::ExportedMetadata& metadata,
    uint64_t last_applied_sequence_id) {
    if (GetKeyCount() != 0 || !client_manager_->GetAllClients().empty()) {
        HAMetricManager::instance().inc_promotion_restore_failures();
        LOG(ERROR) << "RestoreFromStandbyMetadata: target service is not empty"
                   << ", existing_keys=" << GetKeyCount()
                   << ", existing_clients="
                   << client_manager_->GetAllClients().size();
        return ErrorCode::INVALID_PARAMS;
    }

    // Even an empty standby may be behind an existing Redis latest watermark.
    // Seed the allocator before restoring metadata or admitting new writes.
    uint64_t promotion_latest_sequence_id = last_applied_sequence_id;
    if (auto* manager = GetOpLogManager()) {
        auto err = manager->SetInitialSequenceId(last_applied_sequence_id);
        if (err != ErrorCode::OK) {
            HAMetricManager::instance().inc_promotion_restore_failures();
            LOG(ERROR) << "RestoreFromStandbyMetadata: OpLog sequence "
                          "initialization failed"
                       << ", last_applied_sequence_id="
                       << last_applied_sequence_id
                       << ", error=" << toString(err);
            return err;
        }
        promotion_latest_sequence_id = manager->GetLastSequenceId();
    } else if (last_applied_sequence_id > 0) {
        LOG(WARNING) << "RestoreFromStandbyMetadata: cannot set initial OpLog "
                        "sequence without OpLogManager"
                     << ", last_applied_sequence_id="
                     << last_applied_sequence_id;
    }

    size_t restored_clients = 0;
    size_t restored_objects = 0;
    size_t restored_routes = 0;
    size_t skipped_routes = 0;
    size_t skipped_objects = 0;

    for (const auto& [client_id, client_info] : metadata.clients) {
        P2PRegisterClientRequest req;
        req.client_id = client_id;
        req.ip_address = client_info.ip_address;
        req.rpc_port = client_info.rpc_port;
        req.segments = client_info.segments;

        auto result = client_manager_->RegisterClient(req);
        if (!result.has_value()) {
            HAMetricManager::instance().inc_promotion_restore_failures();
            LOG(ERROR) << "RestoreFromStandbyMetadata: failed to restore client"
                       << ", client_id=" << client_id
                       << ", error=" << toString(result.error());
            return result.error();
        }
        ++restored_clients;
    }

    for (const auto& [key, standby_route] : metadata.routes) {
        bool restored_object = false;
        for (const auto& location : standby_route.locations) {
            auto client = client_manager_->GetClient(location.client_id);
            if (!client ||
                !client->QuerySegment(location.segment_id).has_value()) {
                LOG(WARNING)
                    << "RestoreFromStandbyMetadata: skipping route "
                       "with unavailable client or segment"
                    << ", key=" << key << ", client_id=" << location.client_id
                    << ", segment_id=" << location.segment_id;
                ++skipped_routes;
                continue;
            }

            auto& shard = route_shards_[GetRouteShardIndex(key)];
            SharedMutexLocker lock(&shard.mutex);
            auto mutation = shard.table.Publish(key, standby_route.object_size,
                                                location, max_client_per_key_);
            if (!mutation.has_value()) {
                HAMetricManager::instance().inc_promotion_restore_failures();
                LOG(ERROR) << "RestoreFromStandbyMetadata: failed to restore "
                              "route"
                           << ", key=" << key
                           << ", error=" << toString(mutation.error());
                return mutation.error();
            }
            if (mutation->created_key) {
                P2PMasterMetricManager::instance().inc_key_count(1);
                P2PMasterMetricManager::instance().observe_value_size(
                    standby_route.object_size);
                restored_object = true;
            }
            ++restored_routes;
        }
        if (restored_object) {
            ++restored_objects;
        } else if (!GetRouteSnapshot(key).has_value()) {
            ++skipped_objects;
        }
    }

    if (skipped_routes > 0 || skipped_objects > 0) {
        HAMetricManager::instance().set_primary_degraded(true);
        HAMetricManager::instance().inc_promotion_skipped_replicas(
            static_cast<int64_t>(skipped_routes));
        HAMetricManager::instance().inc_promotion_skipped_objects(
            static_cast<int64_t>(skipped_objects));
    }
    if (promotion_latest_sequence_id > last_applied_sequence_id) {
        // New writes cannot repair skipped metadata. Keep the promotion
        // watermarks until this primary role ends or the supervisor resets.
        const auto detail = "oplog_applied_sequence_id=" +
                            std::to_string(last_applied_sequence_id) +
                            ", oplog_latest_sequence_id=" +
                            std::to_string(promotion_latest_sequence_id);
        HAStatusManager::instance().SetDoctorIssue(
            "PROMOTION_CATCHUP_INCOMPLETE", detail);
        LOG(WARNING) << "RestoreFromStandbyMetadata: promoted with incomplete "
                        "OpLog catch-up, "
                     << detail;
    }

    LOG(INFO) << "RestoreFromStandbyMetadata: restored"
              << ", clients=" << restored_clients
              << ", objects=" << restored_objects
              << ", routes=" << restored_routes
              << ", skipped_routes=" << skipped_routes
              << ", skipped_objects=" << skipped_objects
              << ", last_applied_sequence_id=" << last_applied_sequence_id;
    return ErrorCode::OK;
}

}  // namespace mooncake
