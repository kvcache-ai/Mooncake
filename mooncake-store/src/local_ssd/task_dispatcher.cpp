#include "local_ssd/task_dispatcher.h"

#include <algorithm>
#include <mutex>
#include <utility>
#include <vector>

namespace mooncake {

ErrorCode LocalSsdTaskDispatcher::ClientTaskQueue::EnqueuePromotion(
    PromotionTaskItem task) {
    MutexLocker lock(&mutex_);
    auto index = TenantId(task.tenant_id).MakeScopedKey(task.key);
    const uint64_t seq = ++promotion_seq_;
    auto [it, inserted] = pending_promotions_.emplace(
        std::move(index), PromotionEntry{std::move(task), seq});
    if (!inserted) {
        it->second.seq = seq;
        return ErrorCode::OBJECT_ALREADY_EXISTS;
    }
    return ErrorCode::OK;
}

std::vector<PromotionTaskItem>
LocalSsdTaskDispatcher::ClientTaskQueue::TakePromotions(size_t max_items) {
    MutexLocker lock(&mutex_);
    std::vector<PromotionTaskItem> tasks;
    const size_t count = std::min(max_items, pending_promotions_.size());
    if (count == 0) {
        return tasks;
    }
    std::vector<std::pair<uint64_t, std::string>> ranked;
    ranked.reserve(pending_promotions_.size());
    for (const auto& [scoped_key, entry] : pending_promotions_) {
        ranked.emplace_back(entry.seq, scoped_key);
    }
    std::partial_sort(
        ranked.begin(), ranked.begin() + count, ranked.end(),
        [](const auto& a, const auto& b) { return a.first > b.first; });
    tasks.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto node = pending_promotions_.extract(ranked[i].second);
        tasks.push_back(std::move(node.mapped().task));
    }
    return tasks;
}

bool LocalSsdTaskDispatcher::ClientTaskQueue::RemovePromotion(
    const TenantId& tenant_id, std::string_view key) {
    MutexLocker lock(&mutex_);
    return pending_promotions_.erase(tenant_id.MakeScopedKey(key)) != 0;
}

bool LocalSsdTaskDispatcher::ClientTaskQueue::TouchPromotion(
    const TenantId& tenant_id, std::string_view key) {
    MutexLocker lock(&mutex_);
    auto it = pending_promotions_.find(tenant_id.MakeScopedKey(key));
    if (it == pending_promotions_.end()) {
        return false;
    }
    it->second.seq = ++promotion_seq_;
    return true;
}

void LocalSsdTaskDispatcher::ClientTaskQueue::RequestRemoveAll() {
    MutexLocker lock(&mutex_);
    pending_remove_all_ = true;
}

bool LocalSsdTaskDispatcher::ClientTaskQueue::ConsumeRemoveAll() {
    MutexLocker lock(&mutex_);
    return std::exchange(pending_remove_all_, false);
}

ErrorCode LocalSsdTaskDispatcher::RegisterClient(const UUID& client_id) {
    std::unique_lock lock(mutex_);
    if (clients_.contains(client_id)) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    clients_.emplace(client_id, std::make_shared<ClientRecord>());
    return ErrorCode::OK;
}

std::optional<LocalSsdTaskDispatcher::ClientAccess>
LocalSsdTaskDispatcher::FindClient(const UUID& client_id) const {
    std::shared_lock lock(mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return std::nullopt;
    }
    return std::optional<ClientAccess>(std::in_place, client_id, it->second);
}

std::vector<LocalSsdTaskDispatcher::ClientAccess>
LocalSsdTaskDispatcher::SnapshotClients() const {
    std::vector<ClientAccess> clients;
    std::shared_lock lock(mutex_);
    clients.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        clients.emplace_back(client_id, record);
    }
    return clients;
}

bool LocalSsdTaskDispatcher::UnregisterClient(const UUID& client_id) {
    std::shared_ptr<ClientRecord> record;
    {
        std::unique_lock lock(mutex_);
        auto it = clients_.find(client_id);
        if (it == clients_.end()) {
            return false;
        }
        record = std::move(it->second);
        clients_.erase(it);
    }
    std::unique_lock lifecycle_lock(record->lifecycle_mutex);
    return true;
}

ErrorCode LocalSsdTaskDispatcher::EnqueuePromotion(const UUID& client_id,
                                                   PromotionTaskItem task) {
    auto client = FindClient(client_id);
    if (!client) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    return client->record->queue.EnqueuePromotion(std::move(task));
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
LocalSsdTaskDispatcher::TakePromotions(const UUID& client_id,
                                       size_t max_items) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return client->record->queue.TakePromotions(max_items);
}

bool LocalSsdTaskDispatcher::TouchPromotion(const UUID& client_id,
                                            const TenantId& tenant_id,
                                            std::string_view key) {
    auto client = FindClient(client_id);
    return client && client->record->queue.TouchPromotion(tenant_id, key);
}

bool LocalSsdTaskDispatcher::RemovePromotion(const UUID& client_id,
                                             const TenantId& tenant_id,
                                             std::string_view key) {
    auto client = FindClient(client_id);
    return client && client->record->queue.RemovePromotion(tenant_id, key);
}

void LocalSsdTaskDispatcher::RequestRemoveAll() {
    auto clients = SnapshotClients();
    for (auto& client : clients) {
        client.record->queue.RequestRemoveAll();
    }
}

tl::expected<bool, ErrorCode> LocalSsdTaskDispatcher::ConsumeRemoveAll(
    const UUID& client_id) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return client->record->queue.ConsumeRemoveAll();
}

}  // namespace mooncake
