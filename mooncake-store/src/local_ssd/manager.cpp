#include "local_ssd/manager.h"

#include <algorithm>
#include <limits>
#include <mutex>
#include <utility>

namespace mooncake {

namespace {

bool CanAdmitBytes(int64_t used, int64_t capacity, uint64_t bytes,
                   LocalDiskCapacityPolicy policy) noexcept {
    constexpr auto kMax = std::numeric_limits<int64_t>::max();
    if (capacity <= 0 || bytes > static_cast<uint64_t>(kMax)) {
        return false;
    }
    const int64_t delta = static_cast<int64_t>(bytes);
    if (used > kMax - delta) {
        return false;
    }
    const bool fits_free_space =
        used >= 0 && used <= capacity && delta <= capacity - used;
    const bool fits_with_eviction =
        policy == LocalDiskCapacityPolicy::kAllowEviction && delta <= capacity;
    return fits_free_space || fits_with_eviction;
}

bool TryAdmitBytes(std::atomic<int64_t>& used_bytes, int64_t capacity,
                   uint64_t bytes, LocalDiskCapacityPolicy policy) noexcept {
    int64_t used = used_bytes.load(std::memory_order_relaxed);
    while (CanAdmitBytes(used, capacity, bytes, policy)) {
        if (used_bytes.compare_exchange_weak(
                used, used + static_cast<int64_t>(bytes),
                std::memory_order_acq_rel, std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

}  // namespace

std::optional<int64_t> LocalSsdManager::RegisterClient(
    const UUID& client_id, std::string write_endpoint,
    ClientSessionSharedPtr owner_session) {
    std::unique_lock lock(mutex_);
    auto& rec = clients_[client_id];
    std::optional<int64_t> replaced_capacity;
    const bool replace_mount =
        !rec.mount || !rec.mount->valid.load(std::memory_order_acquire) ||
        (owner_session && rec.mount->owner_session != owner_session);
    if (replace_mount) {
        if (rec.mount) {
            rec.mount->valid.store(false, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (rec.mount->owner_session != owner_session) {
                replaced_capacity = rec.total_capacity_bytes.exchange(
                    0, std::memory_order_relaxed);
                rec.write_endpoint.clear();
            }
        }
        rec.mount =
            std::make_shared<LocalDiskMountState>(std::move(owner_session));
    }
    if (!write_endpoint.empty()) {
        rec.write_endpoint = std::move(write_endpoint);
    }
    return replaced_capacity;
}

bool LocalSsdManager::HasClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    return clients_.contains(client_id);
}

std::shared_ptr<LocalDiskMountState> LocalSsdManager::GetMountState(
    const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    return it == clients_.end() ? nullptr : it->second.mount;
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
        // Pairs with AllocateAndInsertMetadata's seq_cst fence so either
        // PutStart sees valid == false or the subsequent sweep sees the key.
        std::atomic_thread_fence(std::memory_order_seq_cst);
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
    auto is_writable = [](const ClientRecord& rec) noexcept {
        return !rec.write_endpoint.empty() && rec.mount &&
               rec.mount->IsServing();
    };
    auto try_one =
        [&](const UUID& owner,
            ClientRecord& rec) -> std::optional<LocalDiskReservation> {
        if (!is_writable(rec) || !TryAdmitBytes(rec.mount->used_bytes,
                                                rec.total_capacity_bytes.load(
                                                    std::memory_order_relaxed),
                                                bytes, capacity_policy)) {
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

    std::vector<std::pair<UUID, ClientRecord*>> others;
    others.reserve(clients_.size());
    for (auto& [owner, rec] : clients_) {
        if (owner != writer_id && is_writable(rec)) {
            others.emplace_back(owner, &rec);
        }
    }
    std::sort(others.begin(), others.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    for (auto& [owner, rec] : others) {
        if (auto res = try_one(owner, *rec)) {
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
