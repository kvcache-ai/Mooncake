#include "local_ssd/manager.h"

#include <mutex>
#include <utility>

namespace mooncake {

ErrorCode LocalSsdManager::RegisterClient(const UUID& client_id,
                                          std::string write_endpoint) {
    std::unique_lock lock(mutex_);
    auto [it, inserted] = clients_.try_emplace(client_id);
    auto& current = it->second.write_endpoint;
    if (!write_endpoint.empty() && (!current || *current != write_endpoint)) {
        current =
            std::make_shared<const std::string>(std::move(write_endpoint));
    }
    return inserted ? ErrorCode::OK : ErrorCode::SEGMENT_ALREADY_EXISTS;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

std::optional<LocalSsdManager::Mount> LocalSsdManager::GetMount(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) return std::nullopt;
    const auto& record = it->second;
    return Mount{record.account, record.write_endpoint};
}

void LocalSsdManager::Mount::AdjustUsedBytes(int64_t delta) const {
    MutexLocker lock(&account_->stats_mutex);
    account_->used_bytes += delta;
}

std::optional<int64_t> LocalSsdManager::UnregisterClient(
    const UUID& client_id, Registration* retired) {
    std::unique_lock lock(mutex_);
    auto node = clients_.extract(client_id);
    if (node.empty()) return std::nullopt;
    const auto& account = node.mapped().account;
    account->registered.store(false, std::memory_order_release);
    lock.unlock();
    if (retired) *retired = Registration(account, &account->registered);
    auto& record = *account;
    MutexLocker stats_lock(&record.stats_mutex);
    return record.total_capacity_bytes;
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
    auto& record = *it->second.account;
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
    auto& record = *it->second.account;
    MutexLocker stats_lock(&record.stats_mutex);
    return Usage{record.total_capacity_bytes, record.used_bytes};
}

std::optional<std::string> LocalSsdManager::TryReserveColdWrite(
    const UUID& client_id, uint64_t bytes, Registration* registration) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || !it->second.write_endpoint) {
        return std::nullopt;
    }
    auto& record = *it->second.account;
    {
        MutexLocker stats_lock(&record.stats_mutex);
        const auto used = record.used_bytes;
        if (used < 0 || used > record.total_capacity_bytes ||
            bytes > static_cast<uint64_t>(record.total_capacity_bytes - used)) {
            return std::nullopt;
        }
        record.used_bytes += static_cast<int64_t>(bytes);
    }
    if (registration)
        *registration = Registration(it->second.account, &record.registered);
    return *it->second.write_endpoint;
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta,
                                      const Registration& expected) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return false;
    }
    auto& record = *it->second.account;
    if (expected && expected.get() != &record.registered) return false;
    MutexLocker stats_lock(&record.stats_mutex);
    record.used_bytes += delta;
    return true;
}

std::optional<std::string> LocalSsdManager::GetWriteEndpoint(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || !it->second.write_endpoint) {
        return std::nullopt;
    }
    return *it->second.write_endpoint;
}

std::vector<UUID> LocalSsdManager::GetWriteEndpointClients() const {
    std::shared_lock lock(mutex_);
    std::vector<UUID> clients;
    clients.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        if (record.write_endpoint) {
            clients.push_back(client_id);
        }
    }
    return clients;
}

}  // namespace mooncake
