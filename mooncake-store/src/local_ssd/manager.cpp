#include "local_ssd/manager.h"

#include <mutex>
#include <utility>

namespace mooncake {

ErrorCode LocalSsdManager::RegisterClient(const UUID& client_id,
                                          std::string write_endpoint,
                                          ClientSessionSharedPtr session) {
    std::unique_lock lock(mutex_);
    auto [it, inserted] = clients_.try_emplace(client_id, std::move(session));
    if (!write_endpoint.empty()) {
        it->second.write_endpoint = std::move(write_endpoint);
    }
    return inserted ? ErrorCode::OK : ErrorCode::SEGMENT_ALREADY_EXISTS;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

LocalDiskRegistrationPtr LocalSsdManager::GetRegistration(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    return it == clients_.end() ? nullptr : it->second.registration;
}

std::optional<int64_t> LocalSsdManager::UnregisterClient(
    const UUID& client_id) {
    std::unique_lock lock(mutex_);
    auto node = clients_.extract(client_id);
    if (node.empty()) {
        return std::nullopt;
    }
    auto& record = node.mapped();
    record.registration->mounted.store(false, std::memory_order_release);
    lock.unlock();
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
    return Usage{
        record.total_capacity_bytes,
        record.registration->used_bytes.load(std::memory_order_relaxed)};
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
        // Retired replica cleanup can release bytes without the ledger lock.
        auto& used_bytes = record.registration->used_bytes;
        auto used = used_bytes.load(std::memory_order_relaxed);
        do {
            if (used < 0 || used > record.total_capacity_bytes ||
                bytes >
                    static_cast<uint64_t>(record.total_capacity_bytes - used)) {
                return std::nullopt;
            }
        } while (!used_bytes.compare_exchange_weak(
            used, used + static_cast<int64_t>(bytes),
            std::memory_order_relaxed));
    }
    return record.write_endpoint;
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return false;
    }
    auto& record = it->second;
    MutexLocker stats_lock(&record.stats_mutex);
    record.registration->used_bytes.fetch_add(delta, std::memory_order_relaxed);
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
