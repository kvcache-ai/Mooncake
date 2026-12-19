#include "local_ssd/manager.h"

#include <algorithm>
#include <limits>
#include <mutex>
#include <utility>

namespace mooncake {

namespace {

bool CanAdmitBytes(int64_t cur, int64_t cap, int64_t delta,
                   LocalDiskCapacityPolicy policy) noexcept {
    if (cap <= 0 || cur > std::numeric_limits<int64_t>::max() - delta) {
        return false;
    }
    const bool fits_free = cur >= 0 && cur <= cap && delta <= cap - cur;
    const bool fits_total =
        policy == LocalDiskCapacityPolicy::kAllowEviction && delta <= cap;
    return fits_free || fits_total;
}

bool TryAdmitBytes(std::atomic<int64_t>& used_bytes, int64_t cap,
                   uint64_t bytes, LocalDiskCapacityPolicy policy) {
    if (bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return false;
    }
    const int64_t delta = static_cast<int64_t>(bytes);
    int64_t cur = used_bytes.load(std::memory_order_relaxed);
    for (;;) {
        if (!CanAdmitBytes(cur, cap, delta, policy)) {
            return false;
        }
        if (used_bytes.compare_exchange_weak(cur, cur + delta,
                                             std::memory_order_acq_rel,
                                             std::memory_order_relaxed)) {
            return true;
        }
    }
}

}  // namespace

ErrorCode LocalSsdManager::RegisterClient(
    const UUID& client_id, std::string write_endpoint,
    ClientSessionSharedPtr owner_session) {
    std::unique_lock lock(mutex_);
    auto [it, inserted] = clients_.try_emplace(client_id);
    auto& rec = it->second;
    const bool replace_mount =
        !rec.mount || !rec.mount->valid.load(std::memory_order_acquire) ||
        (owner_session && rec.mount->owner_session != owner_session);
    if (replace_mount) {
        if (rec.mount) {
            rec.mount->valid.store(false, std::memory_order_release);
        }
        rec.mount =
            std::make_shared<LocalDiskMountState>(std::move(owner_session));
    }
    if (!write_endpoint.empty()) {
        rec.write_endpoint = std::move(write_endpoint);
    }
    return inserted ? ErrorCode::OK : ErrorCode::SEGMENT_ALREADY_EXISTS;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

bool LocalSsdManager::CanAdmit(const UUID& client_id, uint64_t bytes,
                               LocalDiskCapacityPolicy policy) const {
    if (bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return false;
    }
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || it->second.write_endpoint.empty()) {
        return false;
    }
    const auto& mount = it->second.mount;
    if (!mount || !mount->IsActive()) {
        return false;
    }
    const int64_t cap =
        it->second.total_capacity_bytes.load(std::memory_order_relaxed);
    const int64_t cur = mount->used_bytes.load(std::memory_order_relaxed);
    return CanAdmitBytes(cur, cap, static_cast<int64_t>(bytes), policy);
}

std::shared_ptr<LocalDiskMountState> LocalSsdManager::GetMountState(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return nullptr;
    }
    return it->second.mount;
}

std::optional<int64_t> LocalSsdManager::UnregisterClient(
    const UUID& client_id) {
    std::unique_lock lock(mutex_);
    auto node = clients_.extract(client_id);
    if (node.empty()) {
        return std::nullopt;
    }
    auto& record = node.mapped();
    if (record.mount) {
        record.mount->valid.store(false, std::memory_order_release);
    }
    return record.total_capacity_bytes.load(std::memory_order_relaxed);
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
    const int64_t prev = it->second.total_capacity_bytes.exchange(
        bytes, std::memory_order_acq_rel);
    return CapacityChange{prev, bytes};
}

std::optional<LocalSsdManager::Usage> LocalSsdManager::GetUsage(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || !it->second.mount) {
        return std::nullopt;
    }
    return Usage{
        it->second.total_capacity_bytes.load(std::memory_order_relaxed),
        it->second.mount->used_bytes.load(std::memory_order_relaxed)};
}

tl::expected<LocalDiskReservation, ErrorCode> LocalSsdManager::Reserve(
    const UUID& writer_id, uint64_t bytes,
    LocalDiskCapacityPolicy capacity_policy, LocalDiskOwnerScope owner_scope) {
    std::shared_lock lock(mutex_);
    auto try_one =
        [&](const UUID& owner,
            ClientRecord& rec) -> std::optional<LocalDiskReservation> {
        if (rec.write_endpoint.empty() || !rec.mount ||
            !rec.mount->IsActive()) {
            return std::nullopt;
        }
        const int64_t cap =
            rec.total_capacity_bytes.load(std::memory_order_relaxed);
        if (!TryAdmitBytes(rec.mount->used_bytes, cap, bytes,
                           capacity_policy)) {
            return std::nullopt;
        }
        return LocalDiskReservation(owner, rec.write_endpoint, rec.mount,
                                    bytes);
    };

    if (auto it = clients_.find(writer_id); it != clients_.end()) {
        if (auto res = try_one(writer_id, it->second)) {
            return std::move(*res);
        }
    }
    if (owner_scope == LocalDiskOwnerScope::kWriterOnly) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    std::vector<UUID> others;
    others.reserve(clients_.size());
    for (const auto& [owner, rec] : clients_) {
        if (owner != writer_id && !rec.write_endpoint.empty()) {
            others.push_back(owner);
        }
    }
    std::sort(others.begin(), others.end());
    for (const auto& owner : others) {
        auto it = clients_.find(owner);
        if (it == clients_.end()) continue;
        if (auto res = try_one(owner, it->second)) {
            return std::move(*res);
        }
    }
    return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta) {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end() || !it->second.mount) {
        return false;
    }
    it->second.mount->used_bytes.fetch_add(delta, std::memory_order_relaxed);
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
