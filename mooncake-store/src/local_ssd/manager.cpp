#include "local_ssd/manager.h"

#include <algorithm>
#include <iterator>
#include <limits>
#include <mutex>
#include <utility>
#include <vector>

#include "random.h"

namespace mooncake {

LocalSsdTaskMailbox::LocalSsdTaskMailbox(bool enable_offloading,
                                         bool ordered_offloads)
    : enable_offloading_(enable_offloading),
      ordered_offloads_(ordered_offloads) {}

namespace {

uint64_t TokenOf(const OffloadTaskItem& task) { return task.token.value_or(0); }

// Whether `task` is the copy `token` names; 0 names any.
bool MatchesToken(const OffloadTaskItem& task, uint64_t token) {
    return token == 0 || TokenOf(task) == token;
}

bool IsDue(std::chrono::system_clock::time_point expires_at,
           std::chrono::system_clock::time_point now) {
    return expires_at != std::chrono::system_clock::time_point{} &&
           expires_at <= now;
}

// The earlier of two deadlines, where the default value means none.
std::chrono::system_clock::time_point EarlierDeadline(
    std::chrono::system_clock::time_point a,
    std::chrono::system_clock::time_point b) {
    if (a == std::chrono::system_clock::time_point{}) {
        return b;
    }
    if (b == std::chrono::system_clock::time_point{}) {
        return a;
    }
    return std::min(a, b);
}

}  // namespace

ErrorCode LocalSsdTaskMailbox::EnqueueOffload(OffloadTaskItem task,
                                              size_t limit) {
    MutexLocker lock(&mutex_);
    const OffloadEnqueueOptions options{.pending_limit = limit};
    const auto now = SteadyClock::now();
    auto index = TenantId(task.tenant_id).MakeScopedKey(task.key);
    if (auto err = CheckOffloadLocked(index, options, now);
        err != ErrorCode::OK) {
        return err;
    }
    InsertOffloadLocked(std::move(index), std::move(task), options, now);
    return ErrorCode::OK;
}

ErrorCode LocalSsdTaskMailbox::CheckOffloadLocked(
    const std::string& index, const OffloadEnqueueOptions& options,
    SteadyClock::time_point now) const {
    if (!enable_offloading_) {
        return ErrorCode::UNABLE_OFFLOADING;
    }
    if (pending_offloads_.size() >= options.pending_limit) {
        return ErrorCode::KEYS_ULTRA_LIMIT;
    }
    if (options.track && options.max_inflight > 0) {
        if (counted_.objects() >= options.max_inflight) {
            return ErrorCode::KEYS_ULTRA_LIMIT;
        }
        if (options.stall_window.count() > 0 && counted_.objects() > 0 &&
            now - last_progress_ > options.stall_window) {
            return ErrorCode::KEYS_ULTRA_LIMIT;
        }
    }
    if (pending_offloads_.contains(index) ||
        inflight_offloads_.contains(index)) {
        return ErrorCode::OBJECT_ALREADY_EXISTS;
    }
    return ErrorCode::OK;
}

void LocalSsdTaskMailbox::InsertOffloadLocked(
    std::string index, OffloadTaskItem task,
    const OffloadEnqueueOptions& options, SteadyClock::time_point now) {
    const bool counted = options.track && options.max_inflight > 0;
    if (counted) {
        if (counted_.objects() == 0) {
            last_progress_ = now;
        }
        CountLocked(task, /*inflight=*/false, /*add=*/true);
    }
    pending_offloads_.emplace(std::move(index),
                              PendingOffload{.task = std::move(task),
                                             .tracked = options.track,
                                             .counted = counted,
                                             .expires_at = options.expires_at,
                                             .seq = ++offload_seq_});
}

void LocalSsdTaskMailbox::CountLocked(const OffloadTaskItem& task,
                                      bool inflight, bool add) {
    const uint64_t bytes = task.size > 0 ? static_cast<uint64_t>(task.size) : 0;
    auto apply = [&](Counts& counts) {
        auto& objects =
            inflight ? counts.inflight_objects : counts.pending_objects;
        auto& total = inflight ? counts.inflight_bytes : counts.pending_bytes;
        if (add) {
            ++objects;
            total += bytes;
        } else {
            --objects;
            total -= bytes;
        }
    };
    apply(counted_);
    auto it =
        counted_by_tenant_.try_emplace(TenantId(task.tenant_id).value()).first;
    apply(it->second);
    if (it->second.objects() == 0) {
        counted_by_tenant_.erase(it);
    }
}

void LocalSsdTaskMailbox::ErasePendingLocked(PendingMap::iterator it) {
    if (it->second.counted) {
        CountLocked(it->second.task, /*inflight=*/false, /*add=*/false);
    }
    pending_offloads_.erase(it);
}

LocalSsdTaskMailbox::DetachedSource LocalSsdTaskMailbox::EraseInFlightLocked(
    InFlightMap::iterator it) {
    if (it->second.counted) {
        CountLocked(it->second.task, /*inflight=*/true, /*add=*/false);
    }
    DetachedSource source = std::move(it->second.detached_source);
    if (source) {
        --detached_sources_;
    }
    inflight_offloads_.erase(it);
    return source;
}

std::vector<OffloadTaskItem> LocalSsdTaskMailbox::SetOffloadingAndTakePending(
    bool enabled) {
    MutexLocker lock(&mutex_);
    enable_offloading_ = enabled;
    // Delivery order: the map's iteration order or, with ordered_offloads_,
    // enqueue order. The tasks are then moved out in one loop.
    std::vector<PendingMap::iterator> order;
    order.reserve(pending_offloads_.size());
    for (auto it = pending_offloads_.begin(); it != pending_offloads_.end();
         ++it) {
        order.push_back(it);
    }
    if (ordered_offloads_) {
        std::sort(order.begin(), order.end(), [](const auto& a, const auto& b) {
            return a->second.seq < b->second.seq;
        });
    }
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(order.size());
    // Extracting one entry leaves the iterators to the others valid.
    for (auto it : order) {
        auto node = pending_offloads_.extract(it);
        auto& entry = node.mapped();
        if (entry.counted) {
            CountLocked(entry.task, /*inflight=*/false, /*add=*/false);
        }
        if (!enabled || !entry.tracked) {
            tasks.push_back(std::move(entry.task));
            continue;
        }
        // In flight until its copy ends. Enqueue refuses a key pending or in
        // flight, so it is not in flight already.
        tasks.push_back(entry.task);
        if (entry.counted) {
            CountLocked(entry.task, /*inflight=*/true, /*add=*/true);
        }
        inflight_offloads_.emplace(
            std::move(node.key()),
            InFlightOffload{.task = std::move(entry.task),
                            .counted = entry.counted,
                            .expires_at = entry.expires_at,
                            .detached_source = nullptr});
    }
    return tasks;
}

bool LocalSsdTaskMailbox::RemoveOffload(const TenantId& tenant_id,
                                        std::string_view key) {
    MutexLocker lock(&mutex_);
    auto it = pending_offloads_.find(tenant_id.MakeScopedKey(key));
    if (it == pending_offloads_.end()) {
        return false;
    }
    ErasePendingLocked(it);
    return true;
}

ErrorCode LocalSsdTaskMailbox::EnqueuePromotion(PromotionTaskItem task) {
    MutexLocker lock(&mutex_);
    auto index = TenantId(task.tenant_id).MakeScopedKey(task.key);
    const uint64_t seq = ++promotion_seq_;
    auto [it, inserted] = pending_promotions_.emplace(
        std::move(index), PromotionEntry{std::move(task), seq});
    if (!inserted) {
        // Already queued: keep the dedup contract but refresh recency, so a
        // repeated admission moves ahead of stale entries.
        it->second.seq = seq;
        return ErrorCode::OBJECT_ALREADY_EXISTS;
    }
    return ErrorCode::OK;
}

std::vector<PromotionTaskItem> LocalSsdTaskMailbox::TakePromotions(
    size_t max_items) {
    MutexLocker lock(&mutex_);
    std::vector<PromotionTaskItem> tasks;
    const size_t count = std::min(max_items, pending_promotions_.size());
    if (count == 0) {
        return tasks;
    }
    // Global recency order: rank every entry by seq and take the top
    // |count|. Entries left behind stay recency-ordered for the next tick —
    // a backlog larger than max_items never degrades to hash order.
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

bool LocalSsdTaskMailbox::RemovePromotion(const TenantId& tenant_id,
                                          std::string_view key) {
    MutexLocker lock(&mutex_);
    return pending_promotions_.erase(tenant_id.MakeScopedKey(key)) != 0;
}

bool LocalSsdTaskMailbox::TouchPromotion(const TenantId& tenant_id,
                                         std::string_view key) {
    MutexLocker lock(&mutex_);
    auto it = pending_promotions_.find(tenant_id.MakeScopedKey(key));
    if (it == pending_promotions_.end()) {
        return false;
    }
    it->second.seq = ++promotion_seq_;
    return true;
}

void LocalSsdTaskMailbox::RequestRemoveAll() {
    MutexLocker lock(&mutex_);
    pending_remove_all_ = true;
}

bool LocalSsdTaskMailbox::ConsumeRemoveAll() {
    MutexLocker lock(&mutex_);
    return std::exchange(pending_remove_all_, false);
}

LocalSsdManager::LocalSsdManager(bool ordered_offloads)
    : ordered_offloads_(ordered_offloads),
      next_token_(
          randomUniform<uint64_t>(1, std::numeric_limits<uint64_t>::max())) {}

ErrorCode LocalSsdManager::RegisterClient(const UUID& client_id,
                                          bool enable_offloading,
                                          ClientSessionSharedPtr session) {
    std::unique_lock lock(mutex_);
    if (clients_.contains(client_id)) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    clients_.emplace(client_id, std::make_shared<ClientRecord>(
                                    enable_offloading, ordered_offloads_,
                                    std::move(session)));
    return ErrorCode::OK;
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

std::optional<LocalSsdManager::LockedMailboxes> LocalSsdManager::LockMailboxes(
    std::span<const UUID> client_ids, bool require_all) const {
    std::vector<UUID> sorted_ids(client_ids.begin(), client_ids.end());
    std::sort(sorted_ids.begin(), sorted_ids.end());
    sorted_ids.erase(std::unique(sorted_ids.begin(), sorted_ids.end()),
                     sorted_ids.end());

    LockedMailboxes locked;
    locked.clients.reserve(sorted_ids.size());
    for (const auto& client_id : sorted_ids) {
        auto client = FindClient(client_id);
        if (!client) {
            if (require_all) {
                return std::nullopt;
            }
            continue;
        }
        locked.clients.push_back(std::move(*client));
    }
    // In client order, so two of these cannot deadlock.
    locked.locks.reserve(locked.clients.size());
    for (auto& client : locked.clients) {
        locked.locks.emplace_back(client.record->mailbox.mutex_);
    }
    return locked;
}

std::optional<LocalSsdManager::UnregisteredClient>
LocalSsdManager::UnregisterClient(const UUID& client_id) {
    std::shared_ptr<ClientRecord> record;
    {
        std::unique_lock lock(mutex_);
        auto it = clients_.find(client_id);
        if (it == clients_.end()) {
            return std::nullopt;
        }
        record = std::move(it->second);
        record->registration->mounted.store(false, std::memory_order_release);
        clients_.erase(it);
    }

    UnregisteredClient result;
    std::vector<DetachedSource> released;
    {
        std::unique_lock lifecycle_lock(record->lifecycle_mutex);
        {
            MutexLocker stats_lock(&record->stats_mutex);
            result.reported_capacity = record->total_capacity_bytes;
        }
        auto& mailbox = record->mailbox;
        MutexLocker mailbox_lock(&mailbox.mutex_);
        auto add_ended = [&](const OffloadTaskItem& task) {
            result.ended_offloads.push_back(
                EndedOffload{.client_id = client_id,
                             .tenant_id = TenantId(task.tenant_id),
                             .key = task.key,
                             .token = TokenOf(task)});
        };
        for (auto it = mailbox.pending_offloads_.begin();
             it != mailbox.pending_offloads_.end();) {
            if (it->second.tracked) {
                add_ended(it->second.task);
            }
            mailbox.ErasePendingLocked(it++);
        }
        for (auto it = mailbox.inflight_offloads_.begin();
             it != mailbox.inflight_offloads_.end();) {
            add_ended(it->second.task);
            if (auto source = mailbox.EraseInFlightLocked(it++)) {
                released.push_back(std::move(source));
            }
        }
    }
    // `released` goes here, with no lock held.
    return result;
}

LocalDiskRegistrationPtr LocalSsdManager::GetRegistration(
    const UUID& client_id) const {
    auto client = FindClient(client_id);
    return client ? client->record->registration : nullptr;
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
    return Usage{
        record.total_capacity_bytes,
        record.registration->used_bytes.load(std::memory_order_relaxed)};
}

bool LocalSsdManager::TryReserveBytes(const UUID& client_id, uint64_t bytes) {
    auto client = FindClient(client_id);
    if (!client) return false;
    auto& record = *client->record;
    MutexLocker lock(&record.stats_mutex);
    auto& used_bytes = record.registration->used_bytes;
    auto used = used_bytes.load(std::memory_order_relaxed);
    do {
        if (used < 0 || used > record.total_capacity_bytes ||
            bytes > static_cast<uint64_t>(record.total_capacity_bytes - used)) {
            return false;
        }
    } while (!used_bytes.compare_exchange_weak(
        used, used + static_cast<int64_t>(bytes), std::memory_order_relaxed));
    return true;
}

bool LocalSsdManager::AdjustUsedBytes(const UUID& client_id, int64_t delta) {
    auto client = FindClient(client_id);
    if (!client) {
        return false;
    }
    MutexLocker lock(&client->record->stats_mutex);
    client->record->registration->used_bytes.fetch_add(
        delta, std::memory_order_relaxed);
    return true;
}

tl::expected<uint64_t, ErrorCode> LocalSsdManager::EnqueueOffload(
    std::span<const UUID> client_ids, OffloadTaskItem task,
    const OffloadEnqueueOptions& options) NO_THREAD_SAFETY_ANALYSIS {
    if (client_ids.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto locked = LockMailboxes(client_ids, /*require_all=*/true);
    if (!locked) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    const auto now = std::chrono::steady_clock::now();
    const std::string index = TenantId(task.tenant_id).MakeScopedKey(task.key);
    for (const auto& client : locked->clients) {
        auto err =
            client.record->mailbox.CheckOffloadLocked(index, options, now);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }
    uint64_t token = 0;
    if (options.track) {
        do {
            token = next_token_.fetch_add(1, std::memory_order_relaxed);
        } while (token == 0);
        task.token = token;
    } else {
        task.token = std::nullopt;
    }
    for (auto& client : locked->clients) {
        client.record->mailbox.InsertOffloadLocked(index, task, options, now);
    }
    return token;
}

tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
LocalSsdManager::SetOffloadingAndTakePending(const UUID& client_id,
                                             bool enabled) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return client->record->mailbox.SetOffloadingAndTakePending(enabled);
}

bool LocalSsdManager::RemoveOffload(const UUID& client_id,
                                    const TenantId& tenant_id,
                                    std::string_view key) {
    auto client = FindClient(client_id);
    return client && client->record->mailbox.RemoveOffload(tenant_id, key);
}

size_t LocalSsdManager::RemoveOffloadFromAll(const TenantId& tenant_id,
                                             std::string_view key) {
    auto clients = SnapshotClients();
    size_t removed = 0;
    for (auto& client : clients) {
        removed += client.record->mailbox.RemoveOffload(tenant_id, key);
    }
    return removed;
}

bool LocalSsdManager::CancelOffloadsIfAllPending(
    const std::vector<UUID>& client_ids, const TenantId& tenant_id,
    std::string_view key) NO_THREAD_SAFETY_ANALYSIS {
    if (client_ids.empty()) {
        return false;
    }
    // Every mailbox is held before any entry is checked, so a heartbeat
    // drains one either before this starts or after it commits, never
    // leaving a partially cancelled set of mirrors.
    auto locked = LockMailboxes(client_ids, /*require_all=*/true);
    if (!locked) {
        return false;
    }
    const std::string index = tenant_id.MakeScopedKey(key);
    for (const auto& client : locked->clients) {
        if (!client.record->mailbox.pending_offloads_.contains(index)) {
            return false;
        }
    }
    for (auto& client : locked->clients) {
        auto& mailbox = client.record->mailbox;
        mailbox.ErasePendingLocked(mailbox.pending_offloads_.find(index));
    }
    return true;
}

bool LocalSsdManager::CompleteOffload(const UUID& client_id,
                                      const TenantId& tenant_id,
                                      std::string_view key, uint64_t token) {
    DetachedSource released;
    auto client = FindClient(client_id);
    if (!client) {
        return false;
    }
    auto& mailbox = client->record->mailbox;
    MutexLocker lock(&mailbox.mutex_);
    const std::string index = tenant_id.MakeScopedKey(key);
    bool counted = false;
    if (auto it = mailbox.inflight_offloads_.find(index);
        it != mailbox.inflight_offloads_.end() &&
        MatchesToken(it->second.task, token)) {
        counted = it->second.counted;
        released = mailbox.EraseInFlightLocked(it);
    } else if (auto pending = mailbox.pending_offloads_.find(index);
               pending != mailbox.pending_offloads_.end() &&
               pending->second.tracked &&
               MatchesToken(pending->second.task, token)) {
        // Reported before a heartbeat handed it over: a rescan found it.
        counted = pending->second.counted;
        mailbox.ErasePendingLocked(pending);
    } else {
        return false;
    }
    if (counted) {
        mailbox.last_progress_ = std::chrono::steady_clock::now();
    }
    lock.unlock();
    released.reset();
    return true;
}

LocalSsdManager::Detached LocalSsdManager::DetachOffloadSource(
    std::span<const UUID> client_ids, const TenantId& tenant_id,
    std::string_view key, uint64_t token, DetachedSource source,
    std::chrono::system_clock::time_point expires_at)
    NO_THREAD_SAFETY_ANALYSIS {
    Detached result;
    std::vector<DetachedSource> released;
    {
        auto locked = LockMailboxes(client_ids, /*require_all=*/false);
        const std::string index = tenant_id.MakeScopedKey(key);
        for (auto& client : locked->clients) {
            auto& mailbox = client.record->mailbox;
            if (auto it = mailbox.pending_offloads_.find(index);
                it != mailbox.pending_offloads_.end() && it->second.tracked &&
                MatchesToken(it->second.task, token)) {
                mailbox.ErasePendingLocked(it);
                ++result.dropped;
                continue;
            }
            auto it = mailbox.inflight_offloads_.find(index);
            if (it == mailbox.inflight_offloads_.end() ||
                !MatchesToken(it->second.task, token)) {
                continue;
            }
            auto& entry = it->second;
            if (entry.detached_source) {
                released.push_back(std::move(entry.detached_source));
            } else {
                ++mailbox.detached_sources_;
            }
            entry.detached_source = source;
            entry.expires_at = EarlierDeadline(entry.expires_at, expires_at);
            ++result.held_by;
        }
    }
    // The caller's reference and any replaced one go with no lock held.
    source.reset();
    released.clear();
    return result;
}

std::vector<LocalSsdManager::EndedOffload> LocalSsdManager::ReapExpiredOffloads(
    std::chrono::system_clock::time_point now) {
    std::vector<EndedOffload> ended;
    std::vector<DetachedSource> released;
    auto clients = SnapshotClients();
    for (auto& client : clients) {
        auto& mailbox = client.record->mailbox;
        MutexLocker lock(&mailbox.mutex_);
        auto add_ended = [&](const OffloadTaskItem& task) {
            ended.push_back(EndedOffload{.client_id = client.client_id,
                                         .tenant_id = TenantId(task.tenant_id),
                                         .key = task.key,
                                         .token = TokenOf(task)});
        };
        for (auto it = mailbox.pending_offloads_.begin();
             it != mailbox.pending_offloads_.end();) {
            if (it->second.tracked && IsDue(it->second.expires_at, now)) {
                add_ended(it->second.task);
                mailbox.ErasePendingLocked(it++);
            } else {
                ++it;
            }
        }
        for (auto it = mailbox.inflight_offloads_.begin();
             it != mailbox.inflight_offloads_.end();) {
            if (IsDue(it->second.expires_at, now)) {
                add_ended(it->second.task);
                if (auto source = mailbox.EraseInFlightLocked(it++)) {
                    released.push_back(std::move(source));
                }
            } else {
                ++it;
            }
        }
    }
    clients.clear();
    released.clear();
    return ended;
}

std::vector<LocalSsdManager::ClientOffloadState>
LocalSsdManager::GetOffloadStates(const TenantId* tenant_id) const {
    std::vector<ClientOffloadState> states;
    auto clients = SnapshotClients();
    states.reserve(clients.size());
    for (const auto& client : clients) {
        const auto& mailbox = client.record->mailbox;
        MutexLocker lock(&mailbox.mutex_);
        LocalSsdTaskMailbox::Counts counts = mailbox.counted_;
        if (tenant_id != nullptr) {
            auto it = mailbox.counted_by_tenant_.find(tenant_id->value());
            counts = it == mailbox.counted_by_tenant_.end()
                         ? LocalSsdTaskMailbox::Counts{}
                         : it->second;
        }
        states.push_back(
            ClientOffloadState{.client_id = client.client_id,
                               .offloading_enabled = mailbox.enable_offloading_,
                               .pending_objects = counts.pending_objects,
                               .inflight_objects = counts.inflight_objects,
                               .pending_bytes = counts.pending_bytes,
                               .inflight_bytes = counts.inflight_bytes,
                               .detached_sources = mailbox.detached_sources_,
                               .last_progress = mailbox.last_progress_});
    }
    return states;
}

ErrorCode LocalSsdManager::EnqueuePromotion(const UUID& client_id,
                                            PromotionTaskItem task) {
    auto client = FindClient(client_id);
    if (!client) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    return client->record->mailbox.EnqueuePromotion(std::move(task));
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
LocalSsdManager::TakePromotions(const UUID& client_id, size_t max_items) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return client->record->mailbox.TakePromotions(max_items);
}

bool LocalSsdManager::TouchPromotion(const UUID& client_id,
                                     const TenantId& tenant_id,
                                     std::string_view key) {
    auto client = FindClient(client_id);
    return client && client->record->mailbox.TouchPromotion(tenant_id, key);
}

bool LocalSsdManager::RemovePromotion(const UUID& client_id,
                                      const TenantId& tenant_id,
                                      std::string_view key) {
    auto client = FindClient(client_id);
    return client && client->record->mailbox.RemovePromotion(tenant_id, key);
}

void LocalSsdManager::RequestRemoveAll() {
    auto clients = SnapshotClients();
    for (auto& client : clients) {
        client.record->mailbox.RequestRemoveAll();
    }
}

void LocalSsdManager::RequestRemoveAll(const std::vector<UUID>& clients) {
    for (const auto& client_id : clients) {
        auto client = FindClient(client_id);
        if (client) {
            client->record->mailbox.RequestRemoveAll();
        }
    }
}

tl::expected<bool, ErrorCode> LocalSsdManager::ConsumeRemoveAll(
    const UUID& client_id) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return client->record->mailbox.ConsumeRemoveAll();
}

void LocalSsdManager::Clear() {
    ClientMap clients;
    {
        std::unique_lock lock(mutex_);
        for (const auto& [_, record] : clients_) {
            record->registration->mounted.store(false,
                                                std::memory_order_release);
        }
        clients.swap(clients_);
    }
    WaitForOperations(clients);
}

}  // namespace mooncake
