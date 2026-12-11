#include "local_ssd/manager.h"

#include <algorithm>
#include <mutex>
#include <utility>

namespace mooncake {

ErrorCode LocalSsdManager::RegisterClient(const UUID& client_id,
                                          std::string write_endpoint) {
    std::shared_ptr<ClientRecord> existing;
    {
        std::unique_lock lock(mutex_);
        auto it = clients_.find(client_id);
        if (it == clients_.end()) {
            clients_.emplace(client_id, std::make_shared<ClientRecord>(
                                            std::move(write_endpoint)));
            return ErrorCode::OK;
        }
        existing = it->second;
    }

    if (!write_endpoint.empty()) {
        std::shared_lock lifecycle_lock(existing->lifecycle_mutex);
        MutexLocker stats_lock(&existing->stats_mutex);
        existing->write_endpoint = std::move(write_endpoint);
    }
    return ErrorCode::SEGMENT_ALREADY_EXISTS;
}

std::optional<LocalSsdManager::ClientAccess> LocalSsdManager::FindClient(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return std::nullopt;
    }
    return std::optional<ClientAccess>(std::in_place, client_id, it->second);
}

std::vector<LocalSsdManager::ClientAccess> LocalSsdManager::SnapshotClients()
    const {
    std::vector<ClientAccess> clients;
    std::shared_lock lock(mutex_);
    clients.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        clients.emplace_back(client_id, record);
    }
    return clients;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

std::vector<UUID> LocalSsdManager::GetClientIds() const {
    std::vector<UUID> client_ids;
    std::shared_lock lock(mutex_);
    client_ids.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        client_ids.push_back(client_id);
    }
    return client_ids;
}

void LocalSsdManager::WaitForOperations(const ClientMap& clients) {
    for (const auto& [_, record] : clients) {
        std::unique_lock lifecycle_lock(record->lifecycle_mutex);
    }
}

std::optional<int64_t> LocalSsdManager::UnregisterClient(
    const UUID& client_id) {
    std::shared_ptr<ClientRecord> record;
    {
        std::unique_lock lock(mutex_);
        auto it = clients_.find(client_id);
        if (it == clients_.end()) {
            return std::nullopt;
        }
        record = std::move(it->second);
        clients_.erase(it);
    }

    std::unique_lock lifecycle_lock(record->lifecycle_mutex);
    MutexLocker stats_lock(&record->stats_mutex);
    return record->total_capacity_bytes;
}

tl::expected<LocalSsdManager::CapacityChange, ErrorCode>
LocalSsdManager::ReportCapacity(const UUID& client_id, int64_t bytes) {
    if (bytes < 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    auto& record = *client->record;
    MutexLocker stats_lock(&record.stats_mutex);
    CapacityChange change{record.total_capacity_bytes, bytes};
    record.total_capacity_bytes = bytes;
    return change;
}

std::optional<LocalSsdManager::Usage> LocalSsdManager::GetUsage(
    const UUID& client_id) const {
    auto client = FindClient(client_id);
    if (!client) {
        return std::nullopt;
    }
    auto& record = *client->record;
    MutexLocker stats_lock(&record.stats_mutex);
    return Usage{record.total_capacity_bytes,
                 record.used_bytes.load(std::memory_order_relaxed)};
}

bool LocalSsdManager::TryReserveBytes(const UUID& client_id, uint64_t bytes) {
    auto client = FindClient(client_id);
    if (!client) {
        return false;
    }
    auto& record = *client->record;
    MutexLocker lock(&record.stats_mutex);
    auto used = record.used_bytes.load(std::memory_order_relaxed);
    if (used < 0 || used > record.total_capacity_bytes ||
        bytes > static_cast<uint64_t>(record.total_capacity_bytes - used)) {
        return false;
    }
    record.used_bytes.fetch_add(static_cast<int64_t>(bytes),
                                std::memory_order_relaxed);
    return true;
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta) {
    auto client = FindClient(client_id);
    if (!client) {
        return false;
    }
    MutexLocker lock(&client->record->stats_mutex);
    client->record->used_bytes.fetch_add(delta, std::memory_order_relaxed);
    return true;
}

std::optional<std::string> LocalSsdManager::GetWriteEndpoint(
    const UUID& client_id) const {
    auto client = FindClient(client_id);
    if (!client) {
        return std::nullopt;
    }
    auto& record = *client->record;
    MutexLocker stats_lock(&record.stats_mutex);
    if (record.write_endpoint.empty()) {
        return std::nullopt;
    }
    return record.write_endpoint;
}

std::vector<std::pair<UUID, std::string>>
LocalSsdManager::SnapshotWriteEndpoints() const {
    std::vector<std::pair<UUID, std::string>> endpoints;
    auto clients = SnapshotClients();
    endpoints.reserve(clients.size());
    for (const auto& client : clients) {
        auto& record = *client.record;
        MutexLocker stats_lock(&record.stats_mutex);
        if (!record.write_endpoint.empty()) {
            endpoints.emplace_back(client.client_id, record.write_endpoint);
        }
    }
    return endpoints;
}

void LocalSsdManager::Clear() {
    ClientMap clients;
    {
        std::unique_lock lock(mutex_);
        clients.swap(clients_);
    }
    WaitForOperations(clients);
}

}  // namespace mooncake
