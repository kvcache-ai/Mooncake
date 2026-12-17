#include "local_ssd/manager.h"

#include <mutex>
#include <utility>

namespace mooncake {

ErrorCode LocalSsdManager::RegisterClient(const UUID& client_id,
                                          std::string write_endpoint) {
    std::unique_lock lock(mutex_);
    auto [it, inserted] = clients_.try_emplace(client_id);
    if (!write_endpoint.empty()) {
        it->second.write_endpoint = std::move(write_endpoint);
    }
    return inserted ? ErrorCode::OK : ErrorCode::SEGMENT_ALREADY_EXISTS;
}

LocalSsdManager::Mount LocalSsdManager::FindMount(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    return it == clients_.end() ? nullptr : it->second.mounted;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

std::optional<LocalSsdManager::RetiredClient> LocalSsdManager::UnregisterClient(
    const UUID& client_id) {
    std::unique_lock lock(mutex_);
    auto node = clients_.extract(client_id);
    if (!node.empty())
        node.mapped().mounted->store(false, std::memory_order_release);
    lock.unlock();
    if (node.empty()) {
        return std::nullopt;
    }
    auto& record = node.mapped();
    MutexLocker stats_lock(&record.stats_mutex);
    return RetiredClient{std::move(record.mounted),
                         record.total_capacity_bytes};
}

int64_t LocalSsdManager::TakeReportedCapacity() {
    int64_t total = 0;
    std::unique_lock lock(mutex_);
    for (auto& [_, record] : clients_) {
        MutexLocker stats_lock(&record.stats_mutex);
        total += record.total_capacity_bytes;
        record.total_capacity_bytes = 0;
    }
    return total;
}

tl::expected<LocalSsdManager::CapacityChange, ErrorCode>
LocalSsdManager::ReportCapacity(const UUID& client_id, int64_t bytes) {
    if (bytes < 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    auto& record = it->second;
    MutexLocker stats_lock(&record.stats_mutex);
    CapacityChange change{record.total_capacity_bytes, bytes};
    record.total_capacity_bytes = bytes;
    return change;
}

std::optional<LocalSsdManager::Usage> LocalSsdManager::GetUsage(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return std::nullopt;
    }
    auto& record = it->second;
    MutexLocker stats_lock(&record.stats_mutex);
    return Usage{record.total_capacity_bytes, record.used_bytes};
}

std::optional<std::string> LocalSsdManager::TryReserveColdWrite(
    const UUID& client_id, uint64_t bytes) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || it->second.write_endpoint.empty()) {
        return std::nullopt;
    }
    auto& record = it->second;
    {
        MutexLocker stats_lock(&record.stats_mutex);
        const auto used = record.used_bytes;
        if (used < 0 || used > record.total_capacity_bytes ||
            bytes > static_cast<uint64_t>(record.total_capacity_bytes - used)) {
            return std::nullopt;
        }
        record.used_bytes += static_cast<int64_t>(bytes);
    }
    return record.write_endpoint;
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta,
                                      const Mount& expected) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || (expected && it->second.mounted != expected)) {
        return false;
    }
    auto& record = it->second;
    MutexLocker stats_lock(&record.stats_mutex);
    record.used_bytes += delta;
    return true;
}

std::optional<std::string> LocalSsdManager::GetWriteEndpoint(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || it->second.write_endpoint.empty()) {
        return std::nullopt;
    }
    return it->second.write_endpoint;
}

std::vector<UUID> LocalSsdManager::GetWriteEndpointClients() const {
    std::shared_lock lock(mutex_);
    std::vector<UUID> clients;
    clients.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        if (!record.write_endpoint.empty()) {
            clients.push_back(client_id);
        }
    }
    return clients;
}

}  // namespace mooncake
