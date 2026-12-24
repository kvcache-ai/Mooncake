#include "offload/offload_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <limits>
#include <mutex>
#include <utility>

#include "master_metric_manager.h"
#include "random.h"

namespace mooncake {

namespace {

constexpr uint32_t kMaxExpirySec = std::numeric_limits<uint32_t>::max();

bool IsReplicaReadable(const Replica& replica) {
    return replica.is_completed() && replica.is_available();
}

bool MatchesToken(uint64_t entry_token, uint64_t report_token) noexcept {
    return report_token == 0 || entry_token == report_token;
}

bool IsDue(std::chrono::system_clock::time_point expires_at,
           std::chrono::system_clock::time_point now) noexcept {
    return expires_at != std::chrono::system_clock::time_point{} &&
           expires_at <= now;
}

std::chrono::system_clock::time_point EarlierDeadline(
    std::chrono::system_clock::time_point a,
    std::chrono::system_clock::time_point b) noexcept {
    if (a == std::chrono::system_clock::time_point{}) {
        return b;
    }
    if (b == std::chrono::system_clock::time_point{}) {
        return a;
    }
    return std::min(a, b);
}

size_t ClampNonNegative(int64_t v) noexcept {
    return v > 0 ? static_cast<size_t>(v) : 0;
}

uint64_t ClampNonNegativeU64(int64_t v) noexcept {
    return v > 0 ? static_cast<uint64_t>(v) : 0;
}

}  // namespace

uint32_t OffloadManager::SecondsOf(Clock::time_point at) noexcept {
    const auto seconds =
        std::chrono::duration_cast<std::chrono::seconds>(at.time_since_epoch())
            .count();
    return seconds <= 0                   ? 0
           : seconds >= kMaxExpirySec - 1 ? kMaxExpirySec - 1
                                          : static_cast<uint32_t>(seconds);
}

int64_t OffloadManager::SteadyNowNs() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               SteadyClock::now().time_since_epoch())
        .count();
}

void OffloadManager::RelaxMin(std::atomic<uint32_t>& target,
                              uint32_t value) noexcept {
    uint32_t cur = target.load(std::memory_order_relaxed);
    while (value < cur &&
           !target.compare_exchange_weak(cur, value, std::memory_order_release,
                                         std::memory_order_relaxed)) {
    }
}

void OffloadManager::RelaxMax(std::atomic<int64_t>& target,
                              int64_t value) noexcept {
    int64_t cur = target.load(std::memory_order_relaxed);
    while (value > cur &&
           !target.compare_exchange_weak(cur, value, std::memory_order_release,
                                         std::memory_order_relaxed)) {
    }
}

OffloadTaskItem OffloadManager::MakeWireItem(const OffloadTask& task,
                                             int64_t size) {
    return OffloadTaskItem{.tenant_id = task.tenant_id.value(),
                           .key = task.key,
                           .size = size,
                           .token = task.token != 0
                                        ? std::optional<uint64_t>(task.token)
                                        : std::nullopt,
                           .managed_weight = task.managed_weight};
}

bool OffloadManager::TryAdvanceGateToActive(OffloadTask& task) noexcept {
    uint8_t g = task.cancel_gate.load(std::memory_order_acquire);
    while (g == kGateAllPending) {
        if (task.cancel_gate.compare_exchange_weak(g, kGateActive,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
            return true;
        }
    }
    return g == kGateActive;
}

bool OffloadManager::TryDeliverMirror(OffloadTask& task, size_t mirror_idx) {
    if (!TryAdvanceGateToActive(task)) {
        return false;
    }
    Mirror& mirror = task.mirrors[mirror_idx];
    MirrorState expected = MirrorState::kPending;
    const MirrorState next =
        task.token != 0 ? MirrorState::kInFlight : MirrorState::kDelivered;
    if (!mirror.state.compare_exchange_strong(expected, next,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
        return false;
    }
    auto& q = mirror.client->queue;
    q.pending_size.fetch_sub(1, std::memory_order_acq_rel);
    if (task.counted) {
        const int64_t bytes = mirror.size > 0 ? mirror.size : 0;
        const std::string& tenant_value = task.tenant_id.value();
        if (!tenant_value.empty()) {
            q.TransitionNonDefaultTenantToInFlight(tenant_value, bytes);
        }
        q.counted_pending_bytes.fetch_sub(bytes, std::memory_order_relaxed);
        q.counted_inflight_objects.fetch_add(1, std::memory_order_acq_rel);
        q.counted_inflight_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }
    return true;
}

std::optional<OffloadManager::MirrorState> OffloadManager::TryEndMirror(
    OffloadTask& task, size_t mirror_idx, bool pending_only) {
    // Do NOT advance cancel_gate here: ending a pending mirror on one client
    // (e.g. HandleHeartbeat(false) / UnregisterClient) does not deliver any
    // mirror to a worker, so TryCancelPending must still succeed for any
    // remaining pending mirrors. Only TryDeliverMirror advances cancel_gate.
    Mirror& mirror = task.mirrors[mirror_idx];
    MirrorState cur = mirror.state.load(std::memory_order_acquire);
    while (cur != MirrorState::kEnded) {
        if (pending_only && cur != MirrorState::kPending) {
            return std::nullopt;
        }
        if (mirror.state.compare_exchange_weak(cur, MirrorState::kEnded,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            ReleaseEndedMirrorCounters(task, mirror, cur);
            return cur;
        }
    }
    return std::nullopt;
}

void OffloadManager::ReleaseEndedMirrorCounters(OffloadTask& task,
                                                Mirror& mirror,
                                                MirrorState prev) {
    auto& q = mirror.client->queue;
    const int64_t bytes = mirror.size > 0 ? mirror.size : 0;
    if (prev == MirrorState::kPending) {
        q.pending_size.fetch_sub(1, std::memory_order_acq_rel);
        if (task.counted) {
            const std::string& tenant_value = task.tenant_id.value();
            if (!tenant_value.empty()) {
                q.AdjustNonDefaultTenantCount(tenant_value, bytes,
                                              /*inflight=*/false,
                                              /*add=*/false);
            }
            q.counted_pending_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            q.counted_total.fetch_sub(1, std::memory_order_acq_rel);
        }
    } else if (prev == MirrorState::kInFlight) {
        if (task.counted) {
            const std::string& tenant_value = task.tenant_id.value();
            if (!tenant_value.empty()) {
                q.AdjustNonDefaultTenantCount(tenant_value, bytes,
                                              /*inflight=*/true, /*add=*/false);
            }
            q.counted_inflight_objects.fetch_sub(1, std::memory_order_acq_rel);
            q.counted_inflight_bytes.fetch_sub(bytes,
                                               std::memory_order_relaxed);
            q.counted_total.fetch_sub(1, std::memory_order_acq_rel);
        }
        if (mirror.holds_detached.exchange(false, std::memory_order_acq_rel)) {
            q.detached_sources.fetch_sub(1, std::memory_order_acq_rel);
        }
    }
    // kDelivered holds no pending_size or counted counters.
    q.active_tasks.fetch_sub(1, std::memory_order_acq_rel);
    task.live_mirrors.fetch_sub(1, std::memory_order_acq_rel);
}

ErrorCode OffloadManager::ClientQueue::TryReserve(
    const OffloadEnqueueOptions& options, int64_t steady_now_ns,
    Reservation& out) {
    if (!enable_offloading.load(std::memory_order_acquire)) {
        return ErrorCode::UNABLE_OFFLOADING;
    }
    const bool is_counted = options.track && options.max_inflight > 0;
    if (is_counted && options.stall_window.count() > 0 &&
        counted_total.load(std::memory_order_acquire) > 0) {
        const int64_t lp = last_progress_ns.load(std::memory_order_acquire);
        const int64_t window_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                options.stall_window)
                .count();
        if (steady_now_ns - lp > window_ns) {
            return ErrorCode::KEYS_ULTRA_LIMIT;
        }
    }

    size_t p = pending_size.load(std::memory_order_relaxed);
    while (p < options.pending_limit) {
        if (pending_size.compare_exchange_weak(p, p + 1,
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
            out.pending = true;
            break;
        }
    }
    if (!out.pending) {
        return ErrorCode::KEYS_ULTRA_LIMIT;
    }

    if (is_counted) {
        size_t c = counted_total.load(std::memory_order_relaxed);
        while (c < options.max_inflight) {
            if (c == 0) {
                RelaxMax(last_progress_ns, steady_now_ns);
            }
            if (counted_total.compare_exchange_weak(
                    c, c + 1, std::memory_order_acq_rel,
                    std::memory_order_relaxed)) {
                out.counted = true;
                break;
            }
        }
        if (!out.counted) {
            pending_size.fetch_sub(1, std::memory_order_acq_rel);
            out.pending = false;
            return ErrorCode::KEYS_ULTRA_LIMIT;
        }
    }
    return ErrorCode::OK;
}

void OffloadManager::ClientQueue::RollbackReservation(const Reservation& r) {
    if (r.counted) {
        counted_total.fetch_sub(1, std::memory_order_acq_rel);
    }
    if (r.pending) {
        pending_size.fetch_sub(1, std::memory_order_acq_rel);
    }
}

void OffloadManager::ClientQueue::AdjustNonDefaultTenantCount(
    const std::string& tenant_value, int64_t bytes, bool is_inflight,
    bool add) {
    MutexLocker lock(&tenant_counts_mutex);
    const int64_t sign = add ? 1 : -1;
    auto apply = [&](Counts& counts) {
        if (is_inflight) {
            counts.inflight_objects += sign;
            counts.inflight_bytes += sign * bytes;
        } else {
            counts.pending_objects += sign;
            counts.pending_bytes += sign * bytes;
        }
    };
    auto it = counted_by_tenant.try_emplace(tenant_value).first;
    apply(it->second);
    if (it->second.IsZero()) {
        counted_by_tenant.erase(it);
    }
    apply(non_default_counts);
    has_non_default_tenants.store(!non_default_counts.IsZero(),
                                  std::memory_order_release);
}

void OffloadManager::ClientQueue::TransitionNonDefaultTenantToInFlight(
    const std::string& tenant_value, int64_t bytes) {
    MutexLocker lock(&tenant_counts_mutex);
    auto it = counted_by_tenant.try_emplace(tenant_value).first;
    auto transition = [&](Counts& counts) {
        counts.pending_objects -= 1;
        counts.pending_bytes -= bytes;
        counts.inflight_objects += 1;
        counts.inflight_bytes += bytes;
    };
    transition(it->second);
    if (it->second.IsZero()) {
        counted_by_tenant.erase(it);
    }
    transition(non_default_counts);
    has_non_default_tenants.store(!non_default_counts.IsZero(),
                                  std::memory_order_release);
}

OffloadManager::OffloadManager(OwnerResolver resolve_owner,
                               OffloadConfig config,
                               std::chrono::seconds task_timeout,
                               bool ordered_offloads)
    : OffloadManager(std::move(resolve_owner), config, task_timeout,
                     ordered_offloads, EvictOffloadConfig{}) {}

OffloadManager::OffloadManager(OwnerResolver resolve_owner,
                               OffloadConfig config,
                               std::chrono::seconds task_timeout,
                               bool ordered_offloads,
                               EvictOffloadConfig evict_config)
    : resolve_owner_(std::move(resolve_owner)),
      config_(config),
      task_timeout_(task_timeout),
      ordered_offloads_(ordered_offloads),
      evict_config_(evict_config),
      next_token_(
          randomUniform<uint64_t>(1, std::numeric_limits<uint64_t>::max())) {}

OffloadManager::~OffloadManager() {
    for (auto& shard : shards_) {
        shard.tasks.clear();
        shard.detached_tasks.clear();
    }
}

ErrorCode OffloadManager::RegisterClient(const UUID& client_id,
                                         bool enable_offloading) {
    std::unique_lock lock(clients_mutex_);
    if (clients_.contains(client_id)) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    clients_.emplace(client_id, std::make_shared<ClientRecord>(
                                    client_id, enable_offloading));
    return ErrorCode::OK;
}

std::optional<OffloadManager::ClientAccess> OffloadManager::FindClient(
    const UUID& client_id) const {
    std::shared_lock lock(clients_mutex_);
    auto it = clients_.find(client_id);
    if (it == clients_.end()) {
        return std::nullopt;
    }
    return std::optional<ClientAccess>(std::in_place, client_id, it->second);
}

std::vector<OffloadManager::ClientAccess> OffloadManager::SnapshotClients()
    const {
    std::vector<ClientAccess> snapshot;
    std::shared_lock lock(clients_mutex_);
    snapshot.reserve(clients_.size());
    for (const auto& [client_id, record] : clients_) {
        snapshot.emplace_back(client_id, record);
    }
    return snapshot;
}

void OffloadManager::UpdateShardCountLocked(ObjectShard& shard) {
    shard.count.store(
        static_cast<uint32_t>(shard.tasks.size() + shard.detached_tasks.size()),
        std::memory_order_release);
}

OffloadManager::ExtractedEntry OffloadManager::ExtractShardEntryLocked(
    ObjectShard& shard, TaskSet::iterator it) {
    auto node = shard.tasks.extract(it);
    auto task = std::move(node.value());
    boost::container::small_vector<ReplicaPin, 2> pins;
    if (task) {
        // Steal source_pins under shard.mutex so they drop immediately once
        // the caller unlocks shard.mutex, even if a concurrent HandleHeartbeat
        // still holds a temporary shared_ptr<OffloadTask>.
        pins = std::move(task->source_pins);
        task->source_pins.clear();
    }
    UpdateShardCountLocked(shard);
    active_count_.fetch_sub(1, std::memory_order_relaxed);
    return ExtractedEntry{.task = std::move(task),
                          .pins = std::move(pins),
                          .detached_source = nullptr};
}

std::vector<OffloadManager::EndedKey> OffloadManager::FinalizeEndedPendingTasks(
    std::vector<std::shared_ptr<OffloadTask>> candidates) {
    std::vector<ExtractedEntry> released;
    std::vector<EndedKey> ended_keys;
    released.reserve(candidates.size());

    for (auto& task : candidates) {
        if (!task) {
            continue;
        }
        if (task->live_mirrors.load(std::memory_order_acquire) != 0) {
            continue;
        }
        const ScopedKeyView view{&task->tenant_id, task->key};
        const size_t hash =
            ScopedKeyHash::HashParts(task->tenant_id, task->key);
        ObjectShard& shard = shards_[ShardIndexForHash(hash)];
        MutexLocker lock(&shard.mutex);
        auto it = shard.tasks.find(view);
        if (it == shard.tasks.end() || *it != task) {
            continue;
        }
        ended_keys.push_back(EndedKey{task->tenant_id, task->key});
        released.push_back(ExtractShardEntryLocked(shard, it));
    }
    // Drop stolen ReplicaPins and tasks outside all locks before returning.
    candidates.clear();
    released.clear();
    return ended_keys;
}

std::optional<OffloadManager::UnregisterResult>
OffloadManager::UnregisterClient(const UUID& client_id) {
    std::shared_ptr<ClientRecord> record;
    {
        std::unique_lock lock(clients_mutex_);
        auto it = clients_.find(client_id);
        if (it == clients_.end()) {
            return std::nullopt;
        }
        record = std::move(it->second);
        clients_.erase(it);
    }

    std::vector<PendingItem> drained_pending;
    {
        std::unique_lock lifecycle_lock(record->lifecycle_mutex);
        record->unregistered.store(true, std::memory_order_release);
        auto& queue = record->queue;
        queue.enable_offloading.store(false, std::memory_order_release);
        for (auto& stripe : queue.pending_stripes) {
            std::vector<PendingItem> local;
            {
                MutexLocker stripe_lock(&stripe.mutex);
                local.swap(stripe.items);
            }
            if (!local.empty()) {
                drained_pending.insert(drained_pending.end(),
                                       std::make_move_iterator(local.begin()),
                                       std::make_move_iterator(local.end()));
            }
        }
    }

    bool tracked_ended = false;
    std::vector<std::shared_ptr<OffloadTask>> ended_pending_tasks;
    ended_pending_tasks.reserve(drained_pending.size());
    for (auto& item : drained_pending) {
        auto task = item.task.lock();
        if (!task) {
            continue;
        }
        if (TryEndMirror(*task, item.mirror_idx, /*pending_only=*/true)
                .has_value()) {
            if (task->token != 0) {
                tracked_ended = true;
            }
            if (task->live_mirrors.load(std::memory_order_acquire) == 0) {
                ended_pending_tasks.push_back(std::move(task));
            }
        }
    }
    drained_pending.clear();

    std::vector<EndedKey> ended_keys;
    if (record->queue.active_tasks.load(std::memory_order_acquire) == 0) {
        // Fast path: all tasks for this client were pending and just drained.
        ended_keys = FinalizeEndedPendingTasks(std::move(ended_pending_tasks));
    } else {
        // Client still has in-flight / delivered / detached tasks: scan only
        // non-empty ObjectShards and end every mirror belonging to client_id.
        ended_pending_tasks.clear();
        for (auto& shard : shards_) {
            if (shard.count.load(std::memory_order_acquire) == 0) {
                continue;
            }
            std::vector<ExtractedEntry> released;
            {
                MutexLocker lock(&shard.mutex);
                for (auto it = shard.tasks.begin(); it != shard.tasks.end();) {
                    auto& task = *(*it);
                    for (size_t i = 0; i < task.mirrors.size(); ++i) {
                        if (task.mirrors[i].client->client_id == client_id) {
                            if (TryEndMirror(task, i, /*pending_only=*/false)
                                    .has_value() &&
                                task.token != 0) {
                                tracked_ended = true;
                            }
                            break;
                        }
                    }
                    if (task.live_mirrors.load(std::memory_order_acquire) ==
                        0) {
                        ended_keys.push_back(
                            EndedKey{task.tenant_id, task.key});
                        released.push_back(
                            ExtractShardEntryLocked(shard, it++));
                    } else {
                        ++it;
                    }
                }
                for (auto dit = shard.detached_tasks.begin();
                     dit != shard.detached_tasks.end();) {
                    auto& dtask = *(*dit);
                    for (size_t i = 0; i < dtask.mirrors.size(); ++i) {
                        if (dtask.mirrors[i].client->client_id == client_id) {
                            if (TryEndMirror(dtask, i, /*pending_only=*/false)
                                    .has_value()) {
                                tracked_ended = true;
                            }
                            break;
                        }
                    }
                    if (dtask.live_mirrors.load(std::memory_order_acquire) ==
                        0) {
                        DetachedSource ds = std::move(dtask.detached_source);
                        dtask.detached_source.reset();
                        released.push_back(
                            ExtractedEntry{.task = std::move(*dit),
                                           .pins = {},
                                           .detached_source = std::move(ds)});
                        dit = shard.detached_tasks.erase(dit);
                        active_count_.fetch_sub(1, std::memory_order_relaxed);
                    } else {
                        ++dit;
                    }
                }
                UpdateShardCountLocked(shard);
            }
            // `released` drops stolen pins & detached sources outside lock.
        }
    }

    return UnregisterResult{.tracked_ended = tracked_ended,
                            .ended_keys = std::move(ended_keys)};
}

bool OffloadManager::HasActiveOffload(const TenantId& tenant_id,
                                      std::string_view key) const {
    if (active_count_.load(std::memory_order_relaxed) == 0) {
        return false;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    const ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.count.load(std::memory_order_acquire) == 0) {
        return false;
    }
    const ScopedKeyView view{&tenant_id, key};
    MutexLocker lock(&shard.mutex);
    if (shard.tasks.empty()) {
        return false;
    }
    auto it = shard.tasks.find(view);
    if (it == shard.tasks.end() || !(*it)) {
        return false;
    }
    return (*it)->live_mirrors.load(std::memory_order_acquire) > 0;
}

bool OffloadManager::IsRetryDue(const TenantId& tenant_id, std::string_view key,
                                Clock::time_point now) const {
    if (retry_total_.load(std::memory_order_relaxed) == 0) {
        return true;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    const ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.retry_count.load(std::memory_order_acquire) == 0) {
        return true;
    }
    const ScopedKeyView view{&tenant_id, key};
    MutexLocker lock(&shard.mutex);
    auto it = shard.retry_after.find(view);
    if (it == shard.retry_after.end()) {
        return true;
    }
    return SecondsOf(now) >= it->second;
}

void OffloadManager::DelayRetry(const TenantId& tenant_id, std::string_view key,
                                Clock::time_point until) {
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    const uint32_t retry_sec = SecondsOf(until) + 1;
    const ScopedKeyView view{&tenant_id, key};
    {
        MutexLocker lock(&shard.mutex);
        auto it = shard.retry_after.find(view);
        if (it == shard.retry_after.end()) {
            shard.retry_after.emplace(ScopedKey{tenant_id, std::string(key)},
                                      retry_sec);
            shard.retry_count.store(
                static_cast<uint32_t>(shard.retry_after.size()),
                std::memory_order_release);
            retry_total_.fetch_add(1, std::memory_order_relaxed);
        } else {
            it->second = std::max(it->second, retry_sec);
        }
    }
    RelaxMin(earliest_retry_expiry_sec_, retry_sec);
}

eviction::OffloadQueue::Pushed OffloadManager::Push(const TenantId& tenant_id,
                                                    const std::string& key,
                                                    Replica& source,
                                                    Clock::time_point now) {
    StartOptions opts;
    opts.enqueue.pending_limit = config_.offloading_queue_limit;
    if (evict_config_.async_enabled) {
        opts.enqueue.track = true;
        opts.enqueue.max_inflight = evict_config_.owner_room;
        opts.enqueue.stall_window = evict_config_.stall_window;
        opts.enqueue.expires_at = now + task_timeout_;
    } else {
        opts.enqueue.expires_at = now + task_timeout_;
    }
    Replica* ptr = &source;
    return Start(tenant_id, key, std::span<Replica* const>(&ptr, 1), opts, now);
}

bool OffloadManager::AllFull() const {
    std::shared_lock lock(clients_mutex_);
    if (clients_.empty()) {
        return true;
    }
    if (!evict_config_.async_enabled) {
        for (const auto& [_, record] : clients_) {
            const auto& q = record->queue;
            if (q.enable_offloading.load(std::memory_order_acquire) &&
                q.pending_size.load(std::memory_order_acquire) <
                    config_.offloading_queue_limit) {
                return false;
            }
        }
        return true;
    }
    const int64_t now_ns = SteadyNowNs();
    const int64_t window_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            evict_config_.stall_window)
            .count();
    for (const auto& [_, record] : clients_) {
        const auto& q = record->queue;
        if (!q.enable_offloading.load(std::memory_order_acquire)) {
            continue;
        }
        const size_t objects = q.counted_total.load(std::memory_order_acquire);
        const bool stalled =
            window_ns > 0 && objects > 0 &&
            (now_ns - q.last_progress_ns.load(std::memory_order_acquire)) >
                window_ns;
        if (!stalled && objects < evict_config_.owner_room &&
            q.pending_size.load(std::memory_order_acquire) <
                config_.offloading_queue_limit) {
            return false;
        }
    }
    return true;
}

eviction::OffloadQueue::Pushed OffloadManager::Start(
    const TenantId& tenant_id, const std::string& key,
    std::span<Replica* const> sources, const StartOptions& options,
    Clock::time_point now) NO_THREAD_SAFETY_ANALYSIS {
    Pushed pushed;
    if (!config_.enable_offload || sources.empty()) {
        return pushed;
    }

    struct ResolvedCandidate {
        Replica* replica;
        UUID client_id;
        int64_t size;
        std::shared_ptr<ClientRecord> record;
    };
    boost::container::small_vector<ResolvedCandidate, 4> candidates;

    // Resolve segment owners outside all OffloadManager locks.
    for (Replica* replica : sources) {
        if (replica == nullptr || !replica->is_memory_replica() ||
            !IsReplicaReadable(*replica)) {
            continue;
        }
        const auto seg_name = replica->MemorySegmentName();
        if (!seg_name) {
            continue;
        }
        Replica::Descriptor desc;
        if (!replica->getDescriptorIfAvailable(desc) ||
            !desc.is_memory_replica()) {
            continue;
        }
        const auto session = replica->getClientSession();
        if (!session || !session->IsServing()) {
            continue;
        }
        const auto owner = resolve_owner_(*seg_name);
        if (!owner) {
            continue;
        }
        const int64_t size = static_cast<int64_t>(
            desc.get_memory_descriptor().buffer_descriptor.size_);
        bool duplicate_client = false;
        for (const auto& existing : candidates) {
            if (existing.client_id == *owner) {
                duplicate_client = true;
                break;
            }
        }
        if (!duplicate_client) {
            candidates.push_back(ResolvedCandidate{.replica = replica,
                                                   .client_id = *owner,
                                                   .size = size,
                                                   .record = nullptr});
        }
    }

    if (candidates.empty()) {
        return pushed;
    }

    if (candidates.size() > 1) {
        std::sort(candidates.begin(), candidates.end(),
                  [](const ResolvedCandidate& a, const ResolvedCandidate& b) {
                      return a.client_id < b.client_id;
                  });
    }

    // Look up ClientRecords once under a single clients_mutex_ shared lock and
    // run zero-lock fast-path rejection before touching ObjectShard::mutex or
    // ClientRecord::lifecycle_mutex.
    {
        std::shared_lock lock(clients_mutex_);
        for (auto& cand : candidates) {
            auto it = clients_.find(cand.client_id);
            if (it != clients_.end()) {
                cand.record = it->second;
            } else if (!options.best_effort_mirrors) {
                return pushed;
            }
        }
    }

    const bool is_counted =
        options.enqueue.track && options.enqueue.max_inflight > 0;
    const int64_t steady_now_ns = is_counted ? SteadyNowNs() : 0;
    const int64_t stall_window_ns =
        is_counted ? std::chrono::duration_cast<std::chrono::nanoseconds>(
                         options.enqueue.stall_window)
                         .count()
                   : 0;

    if (!options.best_effort_mirrors) {
        for (const auto& cand : candidates) {
            const auto& q = cand.record->queue;
            if (!q.enable_offloading.load(std::memory_order_acquire)) {
                return pushed;
            }
            const bool full_pending =
                q.pending_size.load(std::memory_order_acquire) >=
                options.enqueue.pending_limit;
            bool full_counted = false;
            if (is_counted) {
                const size_t ct =
                    q.counted_total.load(std::memory_order_acquire);
                if (ct >= options.enqueue.max_inflight) {
                    full_counted = true;
                } else if (stall_window_ns > 0 && ct > 0 &&
                           (steady_now_ns - q.last_progress_ns.load(
                                                std::memory_order_acquire)) >
                               stall_window_ns) {
                    full_counted = true;
                }
            }
            if (full_pending || full_counted) {
                if (options.enqueue.track) {
                    MasterMetricManager::instance().inc_offload_evict_no_room();
                } else {
                    MasterMetricManager::instance()
                        .inc_offload_enqueue_rejected(
                            cand.record->client_id_str);
                }
                pushed.result = Pushed::Result::kOwnerFull;
                return pushed;
            }
        }
    }

    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    const size_t stripe_idx = StripeIndexForHash(hash);
    const ScopedKeyView view{&tenant_id, key};

    ExtractedEntry replaced_dead;
    const auto expires_at = options.enqueue.expires_at != Clock::time_point{}
                                ? options.enqueue.expires_at
                                : (now + task_timeout_);

    {
        // Strict lock order: ObjectShard::mutex
        //   -> ClientRecord::lifecycle_mutex(shared)
        //   -> PendingStripe::mutex (sorted by client_id)
        //   -> tenant_counts_mutex (non-default tenants only).
        MutexLocker shard_lock(&shard.mutex);

        if (!shard.tasks.empty()) {
            if (auto it = shard.tasks.find(view); it != shard.tasks.end()) {
                const auto& existing = *it;
                if (existing && existing->live_mirrors.load(
                                    std::memory_order_acquire) > 0) {
                    return pushed;
                }
                replaced_dead = ExtractShardEntryLocked(shard, it);
            }
        }

        struct ReservedMirror {
            ClientAccess client;
            Replica* replica;
            int64_t size;
            ClientQueue::Reservation reservation;
        };
        boost::container::small_vector<ReservedMirror, 2> reserved;

        bool saw_owner_full = false;
        auto rollback_all = [&]() {
            for (auto& m : reserved) {
                m.client.record->queue.RollbackReservation(m.reservation);
            }
            reserved.clear();
        };

        for (auto& cand : candidates) {
            if (!cand.record) {
                continue;
            }
            ClientAccess client(cand.client_id, std::move(cand.record));
            if (client.record->unregistered.load(std::memory_order_acquire)) {
                if (!options.best_effort_mirrors) {
                    rollback_all();
                    return pushed;
                }
                continue;
            }
            ClientQueue::Reservation res;
            const ErrorCode err = client.record->queue.TryReserve(
                options.enqueue, steady_now_ns, res);
            if (err != ErrorCode::OK) {
                if (err == ErrorCode::KEYS_ULTRA_LIMIT) {
                    saw_owner_full = true;
                    if (options.enqueue.track) {
                        MasterMetricManager::instance()
                            .inc_offload_evict_no_room();
                    } else {
                        MasterMetricManager::instance()
                            .inc_offload_enqueue_rejected(
                                client.record->client_id_str);
                    }
                }
                if (!options.best_effort_mirrors) {
                    rollback_all();
                    pushed.result = saw_owner_full ? Pushed::Result::kOwnerFull
                                                   : Pushed::Result::kRejected;
                    return pushed;
                }
                continue;
            }
            reserved.push_back(ReservedMirror{.client = std::move(client),
                                              .replica = cand.replica,
                                              .size = cand.size,
                                              .reservation = res});
        }

        if (reserved.empty()) {
            pushed.result = saw_owner_full ? Pushed::Result::kOwnerFull
                                           : Pushed::Result::kRejected;
            return pushed;
        }

        // Acquire per-client PendingStripe locks in sorted client_id order and
        // linearize enable_offloading against HandleHeartbeat(false).
        boost::container::small_vector<std::unique_lock<Mutex>, 2> stripe_locks;
        for (auto& m : reserved) {
            stripe_locks.emplace_back(
                m.client.record->queue.pending_stripes[stripe_idx].mutex);
        }

        boost::container::small_vector<size_t, 4> accepted_indices;
        for (size_t i = 0; i < reserved.size(); ++i) {
            auto& q = reserved[i].client.record->queue;
            if (!q.enable_offloading.load(std::memory_order_acquire)) {
                if (!options.best_effort_mirrors) {
                    stripe_locks.clear();
                    rollback_all();
                    return pushed;
                }
                q.RollbackReservation(reserved[i].reservation);
                reserved[i].reservation = {};
                continue;
            }
            accepted_indices.push_back(i);
        }

        if (accepted_indices.empty()) {
            stripe_locks.clear();
            rollback_all();
            return pushed;
        }

        uint64_t token = 0;
        if (options.enqueue.track) {
            do {
                token = next_token_.fetch_add(1, std::memory_order_relaxed);
            } while (token == 0);
        }

        auto task = std::make_shared<OffloadTask>(
            tenant_id, key, token, is_counted, options.managed_weight,
            options.weight_operation_id, now, expires_at,
            reserved[accepted_indices.front()].replica->id(),
            static_cast<uint32_t>(accepted_indices.size()));

        const std::string& tenant_value = task->tenant_id.value();
        for (size_t pos = 0; pos < accepted_indices.size(); ++pos) {
            auto& m = reserved[accepted_indices[pos]];
            auto& q = m.client.record->queue;
            const int64_t bytes = m.size > 0 ? m.size : 0;
            const uint64_t seq =
                ordered_offloads_
                    ? (q.offload_seq.fetch_add(1, std::memory_order_relaxed) +
                       1)
                    : 0;
            task->source_pins.push_back(m.replica->Pin());
            task->mirrors.emplace_back(m.client.record, m.size, seq);
            q.active_tasks.fetch_add(1, std::memory_order_release);
            if (is_counted) {
                q.counted_pending_bytes.fetch_add(bytes,
                                                  std::memory_order_relaxed);
                if (!tenant_value.empty()) {
                    q.AdjustNonDefaultTenantCount(tenant_value, bytes,
                                                  /*inflight=*/false,
                                                  /*add=*/true);
                }
            }
        }

        // Publish into ObjectShard first so strong ownership exists before
        // weak_ptr items become visible to HandleHeartbeat.
        std::weak_ptr<OffloadTask> weak_task = task;
        for (size_t pos = 0; pos < accepted_indices.size(); ++pos) {
            auto& m = reserved[accepted_indices[pos]];
            m.client.record->queue.pending_stripes[stripe_idx].items.push_back(
                PendingItem{.task = weak_task,
                            .mirror_idx = static_cast<uint8_t>(pos)});
            MasterMetricManager::instance().inc_offload_enqueued(
                m.client.record->client_id_str);
        }

        if (shard.retry_count.load(std::memory_order_relaxed) > 0) {
            if (auto retry_it = shard.retry_after.find(view);
                retry_it != shard.retry_after.end()) {
                shard.retry_after.erase(retry_it);
                shard.retry_count.store(
                    static_cast<uint32_t>(shard.retry_after.size()),
                    std::memory_order_release);
                retry_total_.fetch_sub(1, std::memory_order_relaxed);
            }
        }

        shard.tasks.emplace(std::move(task));
        UpdateShardCountLocked(shard);
        active_count_.fetch_add(1, std::memory_order_relaxed);

        pushed.result = Pushed::Result::kQueued;
        pushed.token = token;
    }

    RelaxMin(earliest_expiry_sec_, SecondsOf(expires_at));
    // `replaced_dead` drops outside all locks.
    return pushed;
}

OffloadManager::WeightAttach OffloadManager::TryAttachWeightOp(
    const TenantId& tenant_id, std::string_view key,
    const std::optional<uint64_t>& op_id) {
    if (active_count_.load(std::memory_order_relaxed) == 0) {
        return WeightAttach::kNoTask;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.count.load(std::memory_order_acquire) == 0) {
        return WeightAttach::kNoTask;
    }
    const ScopedKeyView view{&tenant_id, key};
    MutexLocker lock(&shard.mutex);
    if (shard.tasks.empty()) {
        return WeightAttach::kNoTask;
    }
    auto it = shard.tasks.find(view);
    if (it == shard.tasks.end() || !(*it)) {
        return WeightAttach::kNoTask;
    }
    auto& task = *(*it);
    if (task.live_mirrors.load(std::memory_order_acquire) == 0) {
        return WeightAttach::kNoTask;
    }
    if (task.weight_operation_id.has_value() &&
        task.weight_operation_id != op_id) {
        return WeightAttach::kConflict;
    }
    if (!task.weight_operation_id.has_value() && op_id.has_value()) {
        task.weight_operation_id = op_id;
    }
    return WeightAttach::kAttached;
}

bool OffloadManager::TryCancelPending(const TenantId& tenant_id,
                                      std::string_view key) {
    if (active_count_.load(std::memory_order_relaxed) == 0) {
        return true;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.count.load(std::memory_order_acquire) == 0) {
        return true;
    }
    const ScopedKeyView view{&tenant_id, key};

    ExtractedEntry released;
    std::string cancelled_client_str;

    {
        MutexLocker shard_lock(&shard.mutex);
        if (shard.tasks.empty()) {
            return true;
        }
        auto it = shard.tasks.find(view);
        if (it == shard.tasks.end() || !(*it)) {
            return true;
        }
        auto& task = *(*it);
        if (task.live_mirrors.load(std::memory_order_acquire) == 0) {
            released = ExtractShardEntryLocked(shard, it);
            return true;
        }
        // Single atomic CAS linearizes strict all-or-nothing cancel against
        // concurrent HandleHeartbeat(true) (TryDeliverMirror) with zero
        // ClientQueue locks. Transition each mirror via CAS (TryEndMirror) so
        // a concurrent HandleHeartbeat(false) / UnregisterClient cannot
        // double-release counters.
        uint8_t expected = kGateAllPending;
        if (!task.cancel_gate.compare_exchange_strong(
                expected, kGateCancelled, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            return false;
        }
        for (size_t i = 0; i < task.mirrors.size(); ++i) {
            (void)TryEndMirror(task, i, /*pending_only=*/true);
        }
        if (!task.mirrors.empty()) {
            cancelled_client_str = task.mirrors.front().client->client_id_str;
        }
        released = ExtractShardEntryLocked(shard, it);
    }

    released.pins.clear();
    released.task.reset();
    if (!cancelled_client_str.empty()) {
        MasterMetricManager::instance().inc_offload_cancelled(
            cancelled_client_str);
    }
    return true;
}

bool OffloadManager::DetachOrCancel(
    const TenantId& tenant_id, std::string_view key,
    const std::function<bool(ReplicaID)>& match_source,
    const std::function<DetachedSource(ReplicaID)>& pop_source) {
    if (active_count_.load(std::memory_order_relaxed) == 0) {
        return false;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.count.load(std::memory_order_acquire) == 0) {
        return false;
    }
    const ScopedKeyView view{&tenant_id, key};

    ExtractedEntry released;
    boost::container::small_vector<ReplicaPin, 2> dropped_pins;
    DetachedSource unused_source;
    std::string cancelled_client_str;
    size_t held_by = 0;

    std::shared_ptr<OffloadTask> candidate;
    ReplicaID primary_source_id = 0;
    if (match_source) {
        {
            MutexLocker shard_lock(&shard.mutex);
            if (shard.tasks.empty()) {
                return false;
            }
            auto it = shard.tasks.find(view);
            if (it == shard.tasks.end() || !(*it)) {
                return false;
            }
            if ((*it)->live_mirrors.load(std::memory_order_acquire) == 0) {
                released = ExtractShardEntryLocked(shard, it);
                return false;
            }
            candidate = *it;
            primary_source_id = candidate->primary_source_id;
        }
        // Invoke match_source outside all OffloadManager locks.
        if (!match_source(primary_source_id)) {
            return false;
        }
    }

    std::shared_ptr<OffloadTask> task;
    bool needs_detach = false;

    {
        MutexLocker shard_lock(&shard.mutex);
        if (shard.tasks.empty()) {
            return false;
        }
        auto it = shard.tasks.find(view);
        if (it == shard.tasks.end() || !(*it)) {
            return false;
        }
        if (candidate && *it != candidate) {
            return false;
        }
        task = *it;
        if (task->live_mirrors.load(std::memory_order_acquire) == 0) {
            released = ExtractShardEntryLocked(shard, it);
            return false;
        }
        primary_source_id = task->primary_source_id;

        dropped_pins = std::move(task->source_pins);
        task->source_pins.clear();

        auto node = shard.tasks.extract(it);
        size_t ended_pending = 0;
        size_t inflight_count = 0;
        for (size_t i = 0; i < task->mirrors.size(); ++i) {
            if (TryEndMirror(*task, i, /*pending_only=*/true).has_value()) {
                ++ended_pending;
                continue;
            }
            const MirrorState st =
                task->mirrors[i].state.load(std::memory_order_acquire);
            if (st == MirrorState::kInFlight) {
                ++inflight_count;
            } else if (st == MirrorState::kDelivered) {
                (void)TryEndMirror(*task, i, /*pending_only=*/false);
            }
        }

        if (ended_pending == task->mirrors.size() && !task->mirrors.empty()) {
            cancelled_client_str = task->mirrors.front().client->client_id_str;
            released.task = std::move(node.value());
            UpdateShardCountLocked(shard);
            active_count_.fetch_sub(1, std::memory_order_relaxed);
        } else if (task->token != 0 && inflight_count > 0) {
            // Keep tracked in-flight copy indexed in detached_tasks so
            // CompleteCopy / ReapExpired / UnregisterClient release its
            // counted quota and any attached DetachedSource.
            task->detached = true;
            shard.detached_tasks.push_back(std::move(node.value()));
            UpdateShardCountLocked(shard);
            needs_detach = static_cast<bool>(pop_source);
        } else {
            released.task = std::move(node.value());
            UpdateShardCountLocked(shard);
            active_count_.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    dropped_pins.clear();
    released.pins.clear();

    uint32_t tightened_sec = kMaxExpirySec;
    if (needs_detach) {
        // Invoke pop_source outside all OffloadManager locks.
        DetachedSource source = pop_source(primary_source_id);
        if (source) {
            MutexLocker shard_lock(&shard.mutex);
            const bool still_detached =
                std::find(shard.detached_tasks.begin(),
                          shard.detached_tasks.end(),
                          task) != shard.detached_tasks.end();
            if (still_detached) {
                const auto tightened_deadline = EarlierDeadline(
                    task->expires_at, task->start_time + task_timeout_);
                for (auto& mirror : task->mirrors) {
                    if (mirror.state.load(std::memory_order_acquire) ==
                        MirrorState::kInFlight) {
                        mirror.holds_detached.store(true,
                                                    std::memory_order_release);
                        mirror.client->queue.detached_sources.fetch_add(
                            1, std::memory_order_acq_rel);
                        ++held_by;
                    }
                }
                if (held_by > 0) {
                    task->expires_at = tightened_deadline;
                    task->detached_source = std::move(source);
                    tightened_sec = SecondsOf(tightened_deadline);
                } else {
                    unused_source = std::move(source);
                }
            } else {
                unused_source = std::move(source);
            }
        }
    }

    if (held_by > 0) {
        RelaxMin(earliest_expiry_sec_, tightened_sec);
    }

    task.reset();
    candidate.reset();
    unused_source.reset();
    released.pins.clear();
    released.task.reset();

    if (!cancelled_client_str.empty()) {
        MasterMetricManager::instance().inc_offload_cancelled(
            cancelled_client_str);
    }
    if (held_by > 0) {
        MasterMetricManager::instance().inc_offload_evict_detached();
    }
    return held_by > 0;
}

tl::expected<OffloadManager::HeartbeatResult, ErrorCode>
OffloadManager::HandleHeartbeat(const UUID& client_id, bool enable_offloading) {
    auto client = FindClient(client_id);
    if (!client) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }

    auto& queue = client->record->queue;
    // Publish the new enable flag before swapping stripes so any Start
    // acquiring a PendingStripe after us linearizes with the new state.
    queue.enable_offloading.store(enable_offloading, std::memory_order_release);

    std::vector<std::pair<uint64_t, OffloadTaskItem>> ordered_taken;
    std::vector<OffloadTaskItem> delivered;
    std::vector<std::shared_ptr<OffloadTask>> ended_on_disable;
    bool tracked_ended = false;

    const size_t est_pending =
        queue.pending_size.load(std::memory_order_relaxed);
    if (enable_offloading && est_pending > 0) {
        if (ordered_offloads_) {
            ordered_taken.reserve(est_pending);
        } else {
            delivered.reserve(est_pending);
        }
    }

    std::vector<PendingItem> local;
    for (auto& stripe : queue.pending_stripes) {
        local.clear();
        {
            MutexLocker lock(&stripe.mutex);
            if (stripe.items.empty()) {
                continue;
            }
            local.swap(stripe.items);
        }

        // Process swapped items outside PendingStripe::mutex.
        for (auto& item : local) {
            auto task = item.task.lock();
            if (!task) {
                continue;
            }
            if (!enable_offloading) {
                if (TryEndMirror(*task, item.mirror_idx, /*pending_only=*/true)
                        .has_value()) {
                    if (task->token != 0) {
                        tracked_ended = true;
                    }
                    if (task->live_mirrors.load(std::memory_order_acquire) ==
                        0) {
                        ended_on_disable.push_back(std::move(task));
                    }
                }
                continue;
            }

            if (!TryDeliverMirror(*task, item.mirror_idx)) {
                continue;
            }
            const Mirror& mirror = task->mirrors[item.mirror_idx];
            OffloadTaskItem wire = MakeWireItem(*task, mirror.size);
            if (ordered_offloads_) {
                ordered_taken.emplace_back(mirror.seq, std::move(wire));
            } else {
                delivered.push_back(std::move(wire));
            }
        }
    }

    // Release ClientRecord::lifecycle_mutex before FinalizeEndedPendingTasks
    // acquires ObjectShard::mutex to keep the lock order strictly monotonic.
    client.reset();

    if (ordered_offloads_ && !ordered_taken.empty()) {
        std::sort(
            ordered_taken.begin(), ordered_taken.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
        delivered.reserve(ordered_taken.size());
        for (auto& [seq, item] : ordered_taken) {
            (void)seq;
            delivered.push_back(std::move(item));
        }
    }

    std::vector<EndedKey> ended_keys;
    if (!ended_on_disable.empty()) {
        ended_keys = FinalizeEndedPendingTasks(std::move(ended_on_disable));
    }

    return HeartbeatResult{.tasks = std::move(delivered),
                           .tracked_ended = tracked_ended,
                           .ended_keys = std::move(ended_keys)};
}

OffloadManager::AckResult OffloadManager::CompleteCopy(
    const UUID& client_id, const TenantId& tenant_id, std::string_view key,
    uint64_t token, bool succeeded, Clock::time_point nack_backoff_until) {
    AckResult result;
    if (active_count_.load(std::memory_order_relaxed) == 0) {
        return result;
    }
    const size_t hash = ScopedKeyHash::HashParts(tenant_id, key);
    ObjectShard& shard = shards_[ShardIndexForHash(hash)];
    if (shard.count.load(std::memory_order_acquire) == 0) {
        return result;
    }
    const ScopedKeyView view{&tenant_id, key};

    boost::container::small_vector<ExtractedEntry, 2> released;
    uint32_t recorded_retry_sec = 0;
    {
        MutexLocker shard_lock(&shard.mutex);

        // 1. Active task lookup (single lock, zero client/stripe locks).
        if (!shard.tasks.empty()) {
            if (auto it = shard.tasks.find(view);
                it != shard.tasks.end() && (*it) &&
                MatchesToken((*it)->token, token)) {
                auto& task = *(*it);
                if (task.token == 0) {
                    if (task.live_mirrors.load(std::memory_order_acquire) > 0) {
                        result.matched = true;
                        result.queued_at = task.start_time;
                        result.task_ended = true;
                        for (size_t i = 0; i < task.mirrors.size(); ++i) {
                            (void)TryEndMirror(task, i, /*pending_only=*/false);
                        }
                        if (!succeeded) {
                            result.failed_weight_operation_id =
                                task.weight_operation_id;
                        }
                        released.push_back(ExtractShardEntryLocked(shard, it));
                    }
                } else {
                    for (size_t i = 0; i < task.mirrors.size(); ++i) {
                        if (task.mirrors[i].client->client_id != client_id) {
                            continue;
                        }
                        auto prev =
                            TryEndMirror(task, i, /*pending_only=*/false);
                        if (prev.has_value()) {
                            result.tracked_ended = true;
                            if (task.counted) {
                                task.mirrors[i]
                                    .client->queue.last_progress_ns.store(
                                        SteadyNowNs(),
                                        std::memory_order_release);
                            }
                            result.matched = true;
                            result.queued_at = task.start_time;
                            result.evict_copy = !task.managed_weight;
                            if (task.live_mirrors.load(
                                    std::memory_order_acquire) == 0) {
                                result.task_ended = true;
                                if (!succeeded) {
                                    result.failed_weight_operation_id =
                                        task.weight_operation_id;
                                    if (nack_backoff_until !=
                                        Clock::time_point{}) {
                                        const uint32_t retry_sec =
                                            SecondsOf(nack_backoff_until) + 1;
                                        recorded_retry_sec = retry_sec;
                                        auto rit = shard.retry_after.find(view);
                                        if (rit == shard.retry_after.end()) {
                                            shard.retry_after.emplace(
                                                ScopedKey{tenant_id,
                                                          std::string(key)},
                                                retry_sec);
                                            shard.retry_count.store(
                                                static_cast<uint32_t>(
                                                    shard.retry_after.size()),
                                                std::memory_order_release);
                                            retry_total_.fetch_add(
                                                1, std::memory_order_relaxed);
                                        } else {
                                            rit->second = std::max(rit->second,
                                                                   retry_sec);
                                        }
                                    }
                                }
                                released.push_back(
                                    ExtractShardEntryLocked(shard, it));
                            }
                        }
                        break;
                    }
                }
            }
        }

        // 2. Detached in-flight task lookup (only when a previous task for
        // this key was detached while still in flight on the worker).
        if (!result.tracked_ended && !shard.detached_tasks.empty()) {
            for (auto dit = shard.detached_tasks.begin();
                 dit != shard.detached_tasks.end(); ++dit) {
                auto& dtask = *(*dit);
                if (dtask.tenant_id != tenant_id || dtask.key != key ||
                    !MatchesToken(dtask.token, token)) {
                    continue;
                }
                for (size_t i = 0; i < dtask.mirrors.size(); ++i) {
                    if (dtask.mirrors[i].client->client_id != client_id) {
                        continue;
                    }
                    auto prev = TryEndMirror(dtask, i, /*pending_only=*/false);
                    if (prev.has_value()) {
                        result.tracked_ended = true;
                        if (dtask.detached_source) {
                            result.released_detached = dtask.detached_source;
                        }
                        if (dtask.counted) {
                            dtask.mirrors[i]
                                .client->queue.last_progress_ns.store(
                                    SteadyNowNs(), std::memory_order_release);
                        }
                        if (dtask.live_mirrors.load(
                                std::memory_order_acquire) == 0) {
                            if (dtask.detached_source) {
                                result.released_detached =
                                    std::move(dtask.detached_source);
                                dtask.detached_source.reset();
                            }
                            released.push_back(
                                ExtractedEntry{.task = std::move(*dit),
                                               .pins = {},
                                               .detached_source = nullptr});
                            shard.detached_tasks.erase(dit);
                            UpdateShardCountLocked(shard);
                            active_count_.fetch_sub(1,
                                                    std::memory_order_relaxed);
                        }
                    }
                    break;
                }
                if (result.tracked_ended) {
                    break;
                }
            }
        }
    }

    if (recorded_retry_sec != 0) {
        RelaxMin(earliest_retry_expiry_sec_, recorded_retry_sec);
    }

    released.clear();
    if (!succeeded && result.matched && result.task_ended) {
        MasterMetricManager::instance().inc_offload_failed(
            UuidToString(client_id));
    }
    return result;
}

OffloadManager::ReapResult OffloadManager::ReapExpired(Clock::time_point now) {
    ReapResult result;

    // O(1) short-circuit until the earliest known task or retry deadline is
    // due (covers both tracked and untracked tasks in one unified pass).
    const uint32_t now_sec = SecondsOf(now);
    const uint32_t prev_expiry_min =
        earliest_expiry_sec_.load(std::memory_order_acquire);
    const uint32_t prev_retry_min =
        earliest_retry_expiry_sec_.load(std::memory_order_acquire);
    const bool check_tasks =
        active_count_.load(std::memory_order_relaxed) > 0 &&
        now_sec >= prev_expiry_min;
    const bool check_retries =
        retry_total_.load(std::memory_order_relaxed) > 0 &&
        now_sec >= prev_retry_min;

    if (!check_tasks && !check_retries) {
        return result;
    }

    // Reset watermarks BEFORE scanning shards 0..255, then RelaxMin with the
    // observed minimums after the scan. Any Start / DelayRetry inserting into
    // a shard after we scan it runs RelaxMin AFTER this exchange, so its
    // deadline is never overwritten to kMaxExpirySec.
    if (check_tasks) {
        earliest_expiry_sec_.exchange(kMaxExpirySec, std::memory_order_acq_rel);
    }
    if (check_retries) {
        earliest_retry_expiry_sec_.exchange(kMaxExpirySec,
                                            std::memory_order_acq_rel);
    }

    uint32_t next_expiry_min = kMaxExpirySec;
    uint32_t next_retry_min = kMaxExpirySec;

    for (auto& shard : shards_) {
        const bool shard_has_tasks =
            check_tasks && shard.count.load(std::memory_order_acquire) > 0;
        const bool shard_has_retries =
            check_retries &&
            shard.retry_count.load(std::memory_order_acquire) > 0;
        if (!shard_has_tasks && !shard_has_retries) {
            continue;
        }
        std::vector<ExtractedEntry> released;
        {
            MutexLocker lock(&shard.mutex);
            if (shard_has_tasks) {
                for (auto it = shard.tasks.begin(); it != shard.tasks.end();) {
                    auto& task = *(*it);
                    if (IsDue(task.expires_at, now)) {
                        if (task.token == 0) {
                            LOG(WARNING)
                                << "Offloading task expired for key: "
                                << task.key << " tenant=" << task.tenant_id;
                        }
                        size_t ended_mirrors = 0;
                        for (size_t i = 0; i < task.mirrors.size(); ++i) {
                            if (TryEndMirror(task, i, /*pending_only=*/false)
                                    .has_value()) {
                                ++ended_mirrors;
                            }
                        }
                        if (task.token != 0 && ended_mirrors > 0) {
                            result.tracked_ended = true;
                            result.expired_count += ended_mirrors;
                        } else if (task.token == 0) {
                            ++result.expired_count;
                        }
                        result.ended_keys.push_back(
                            EndedKey{task.tenant_id, task.key});
                        released.push_back(
                            ExtractShardEntryLocked(shard, it++));
                        continue;
                    }
                    if (task.expires_at != Clock::time_point{}) {
                        next_expiry_min = std::min(next_expiry_min,
                                                   SecondsOf(task.expires_at));
                    }
                    ++it;
                }
                for (auto dit = shard.detached_tasks.begin();
                     dit != shard.detached_tasks.end();) {
                    auto& dtask = *(*dit);
                    if (IsDue(dtask.expires_at, now)) {
                        size_t ended_mirrors = 0;
                        for (size_t i = 0; i < dtask.mirrors.size(); ++i) {
                            if (TryEndMirror(dtask, i, /*pending_only=*/false)
                                    .has_value()) {
                                ++ended_mirrors;
                            }
                        }
                        if (ended_mirrors > 0) {
                            result.tracked_ended = true;
                            result.expired_count += ended_mirrors;
                        }
                        DetachedSource ds = std::move(dtask.detached_source);
                        dtask.detached_source.reset();
                        released.push_back(
                            ExtractedEntry{.task = std::move(*dit),
                                           .pins = {},
                                           .detached_source = std::move(ds)});
                        dit = shard.detached_tasks.erase(dit);
                        active_count_.fetch_sub(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (dtask.expires_at != Clock::time_point{}) {
                        next_expiry_min = std::min(next_expiry_min,
                                                   SecondsOf(dtask.expires_at));
                    }
                    ++dit;
                }
                UpdateShardCountLocked(shard);
            }
            if (shard_has_retries) {
                for (auto rit = shard.retry_after.begin();
                     rit != shard.retry_after.end();) {
                    if (now_sec >= rit->second) {
                        rit = shard.retry_after.erase(rit);
                        retry_total_.fetch_sub(1, std::memory_order_relaxed);
                    } else {
                        next_retry_min = std::min(next_retry_min, rit->second);
                        ++rit;
                    }
                }
                shard.retry_count.store(
                    static_cast<uint32_t>(shard.retry_after.size()),
                    std::memory_order_release);
            }
        }
        // `released` drops stolen pins & detached sources outside shard lock
        // before callers refile keys.
    }

    if (check_tasks && next_expiry_min < kMaxExpirySec) {
        RelaxMin(earliest_expiry_sec_, next_expiry_min);
    }
    if (check_retries && next_retry_min < kMaxExpirySec) {
        RelaxMin(earliest_retry_expiry_sec_, next_retry_min);
    }

    return result;
}

std::vector<OffloadManager::ClientOffloadState>
OffloadManager::GetOffloadStates(const TenantId* tenant_id) const {
    std::vector<ClientOffloadState> states;
    auto clients = SnapshotClients();
    states.reserve(clients.size());
    for (const auto& client : clients) {
        const auto& q = client.record->queue;
        const bool enabled =
            q.enable_offloading.load(std::memory_order_acquire);
        const size_t detached =
            q.detached_sources.load(std::memory_order_acquire);
        const auto last_progress =
            SteadyClock::time_point(std::chrono::nanoseconds(
                q.last_progress_ns.load(std::memory_order_acquire)));
        if (tenant_id == nullptr ||
            (tenant_id->value().empty() &&
             !q.has_non_default_tenants.load(std::memory_order_acquire))) {
            const size_t inflight = ClampNonNegative(
                q.counted_inflight_objects.load(std::memory_order_acquire));
            const size_t total =
                q.counted_total.load(std::memory_order_acquire);
            const size_t pending = total > inflight ? total - inflight : 0;
            states.push_back(ClientOffloadState{
                .client_id = client.client_id,
                .offloading_enabled = enabled,
                .pending_objects = pending,
                .inflight_objects = inflight,
                .pending_bytes = ClampNonNegativeU64(
                    q.counted_pending_bytes.load(std::memory_order_relaxed)),
                .inflight_bytes = ClampNonNegativeU64(
                    q.counted_inflight_bytes.load(std::memory_order_relaxed)),
                .detached_sources = detached,
                .last_progress = last_progress});
        } else if (tenant_id->value().empty()) {
            Counts nd;
            {
                MutexLocker lock(&q.tenant_counts_mutex);
                nd = q.non_default_counts;
            }
            const size_t inflight = ClampNonNegative(
                q.counted_inflight_objects.load(std::memory_order_acquire));
            const size_t total =
                q.counted_total.load(std::memory_order_acquire);
            const size_t pending = total > inflight ? total - inflight : 0;
            const uint64_t pending_bytes = ClampNonNegativeU64(
                q.counted_pending_bytes.load(std::memory_order_relaxed));
            const uint64_t inflight_bytes = ClampNonNegativeU64(
                q.counted_inflight_bytes.load(std::memory_order_relaxed));
            const size_t nd_pending = ClampNonNegative(nd.pending_objects);
            const size_t nd_inflight = ClampNonNegative(nd.inflight_objects);
            const uint64_t nd_pbytes = ClampNonNegativeU64(nd.pending_bytes);
            const uint64_t nd_ibytes = ClampNonNegativeU64(nd.inflight_bytes);
            states.push_back(ClientOffloadState{
                .client_id = client.client_id,
                .offloading_enabled = enabled,
                .pending_objects =
                    pending > nd_pending ? pending - nd_pending : 0,
                .inflight_objects =
                    inflight > nd_inflight ? inflight - nd_inflight : 0,
                .pending_bytes =
                    pending_bytes > nd_pbytes ? pending_bytes - nd_pbytes : 0,
                .inflight_bytes =
                    inflight_bytes > nd_ibytes ? inflight_bytes - nd_ibytes : 0,
                .detached_sources = detached,
                .last_progress = last_progress});
        } else {
            Counts counts;
            {
                MutexLocker lock(&q.tenant_counts_mutex);
                auto it = q.counted_by_tenant.find(tenant_id->value());
                if (it != q.counted_by_tenant.end()) {
                    counts = it->second;
                }
            }
            states.push_back(ClientOffloadState{
                .client_id = client.client_id,
                .offloading_enabled = enabled,
                .pending_objects = ClampNonNegative(counts.pending_objects),
                .inflight_objects = ClampNonNegative(counts.inflight_objects),
                .pending_bytes = ClampNonNegativeU64(counts.pending_bytes),
                .inflight_bytes = ClampNonNegativeU64(counts.inflight_bytes),
                .detached_sources = detached,
                .last_progress = last_progress});
        }
    }
    return states;
}

}  // namespace mooncake
