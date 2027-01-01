#include "client/data_manager/migration_engine.h"

#include <algorithm>
#include <utility>

#include <glog/logging.h>

namespace mooncake {

MigrationEngine::MigrationEngine(MultiTiler* tilers, BlockRegistry* registry,
                                 P2PLocalCopyEngine* copy_engine,
                                 MetadataCallbacks* callbacks,
                                 AllocateBlockCallback allocate_block,
                                 std::shared_ptr<Clock> clock,
                                 const MigrationSchedulerConfig& scheduler)
    : tilers_(tilers),
      registry_(registry),
      copy_engine_(copy_engine),
      callbacks_(callbacks),
      allocate_block_(std::move(allocate_block)),
      clock_(clock != nullptr ? std::move(clock)
                              : std::make_shared<SteadyClock>()),
      scheduler_(scheduler) {
    CHECK(tilers_ != nullptr && registry_ != nullptr && copy_engine_ != nullptr)
        << "MigrationEngine requires tilers, a registry and a copy engine";
}

tl::expected<void, ErrorCode> MigrationEngine::execute(
    const MovementRequest& request) {
    {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.executed;
    }
    auto note_stale = [this] {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.stale;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    };
    auto note_expired = [this] {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.deadline_exceeded;
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    };
    // Checked on both sides of the copy, and that is not belt and braces: a
    // check only before it would still let a multi-gigabyte copy run for
    // minutes past a deadline the caller set, and a check only after it would
    // do the whole copy before noticing. The field was set to now+30s and read
    // nowhere at all before this.
    const auto expired = [this, &request] {
        return request.deadline.has_value() &&
               clock_->now() >= *request.deadline;
    };
    if (expired()) return note_expired();

    if (request.destination_tiler == UUID{0, 0}) {
        LOG_EVERY_N(ERROR, 100)
            << "Missing migration destination, key=" << request.key
            << ", source=" << request.source_tiler
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TilerManager* source = tilers_->find(request.source_tiler);
    TilerManager* destination = tilers_->find(request.destination_tiler);
    if (source == nullptr || destination == nullptr) return note_stale();
    if (source == destination) {
        LOG_EVERY_N(ERROR, 100)
            << "Migration source equals destination, key=" << request.key
            << ", tier=" << request.source_tiler
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Staleness check 1: the identity may already be gone.
    auto registration = request.registration.lock();
    if (!registration.has_value() || registration->is_retired()) {
        return note_stale();
    }
    // Staleness check 2: the key may have been deleted and recreated, which
    // mints a new identity; this one would then name a detached block.
    if (!registry_->is_canonical(*registration)) return note_stale();

    // Staleness check 3: the block itself may have been replaced.
    auto matched = source->match(*registration);
    if (!matched || !(matched->id() == request.source_block_id)) {
        return note_stale();
    }
    // The snapshot keeps the source alive for the whole copy, even if a
    // concurrent Delete detaches it meanwhile.
    ImmutableBlock source_block = std::move(matched.value());
    const size_t size_bytes = source_block.size();

    if (request.kind == MovementKind::MIGRATE) {
        bool backed = false;
        {
            auto guard = registration->lock_mutation();
            if (guard.is_retired() || !registry_->is_canonical(*registration))
                return note_stale();
            auto current = source->match(*registration);
            if (!current || !(current->id() == request.source_block_id))
                return note_stale();
            if (destination->match(*registration)) {
                if (expired()) return note_expired();
                auto removed =
                    source->delete_key(*registration, request.source_block_id,
                                       /*defer_notify=*/true);
                backed = removed.has_value();
            }
        }
        if (backed) {
            source->notify_deleted(*registration, request.source_block_id,
                                   size_bytes);
            if (callbacks_ && callbacks_->remove_replica) {
                auto removed = callbacks_->remove_replica(registration->key(),
                                                          source->id());
                if (!removed) {
                    LOG_EVERY_N(WARNING, 100)
                        << "Replica removal notification failed after "
                           "migration, key="
                        << registration->key() << ", tier=" << source->id()
                        << ", error=" << removed.error();
                }
            }
            if (movement_observer_)
                movement_observer_(source->id(), destination->id());
            std::lock_guard<std::mutex> lock(stats_mu_);
            ++stats_.succeeded;
            return {};
        }
    }

    auto target = allocate_block_(destination->id(), size_bytes,
                                  /*alignment=*/0, AllocationSource::MIGRATION);
    if (!target) {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.allocate_failed;
        return tl::make_unexpected(target.error());
    }

    if (expired()) return note_expired();
    auto copied = copy_engine_->copy(source_block, target.value());
    if (!copied) {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.copy_failed;
        // The destination is dropped by MutableBlock's destructor; the source
        // is untouched.
        return tl::make_unexpected(copied.error());
    }

    auto completed =
        std::move(target.value()).complete(std::string(registration->key()));
    if (!completed) {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.copy_failed;
        return tl::make_unexpected(completed.error());
    }

    // Captured inside the guard, published outside it. Publishing under the
    // key's mutation guard would push into an event queue -- and, on a full
    // queue, run a whole inline fan-out -- while the key is locked, delaying
    // other mutations and potentially re-entering metadata code.
    // After the copy and before the guard: publishing a block whose deadline
    // has passed is worse than dropping it, because the caller has already
    // given up and may have arranged the move some other way.
    if (expired()) return note_expired();

    BlockId registered_id;
    size_t registered_size = 0;
    bool source_removed = false;
    {
        // Re-checked under the mutation guard: a large copy takes long enough
        // for the key to be deleted, recreated or rewritten meanwhile, and
        // publishing the copy then would resurrect data the caller deleted.
        auto guard = registration->lock_mutation();
        if (guard.is_retired() || !registry_->is_canonical(*registration)) {
            return note_stale();
        }
        auto current = source->match(*registration);
        if (!current || !(current->id() == request.source_block_id)) {
            return note_stale();
        }

        auto registered = destination->register_with_handle(
            std::move(completed.value()), *registration, /*defer_notify=*/true);
        if (!registered) {
            std::lock_guard<std::mutex> lock(stats_mu_);
            ++stats_.register_failed;
            return tl::make_unexpected(registered.error());
        }
        registered_id = registered->id();
        registered_size = registered->size();

        if (request.kind == MovementKind::MIGRATE) {
            // Only now: the destination is registered and matchable, so the
            // object never stops existing somewhere.
            auto removed =
                source->delete_key(*registration, request.source_block_id,
                                   /*defer_notify=*/true);
            if (!removed) {
                LOG(WARNING) << "Migrated key=" << registration->key()
                             << " but its source replica was already gone";
            } else {
                source_removed = true;
            }
        }
    }

    // The deferred halves, with no lock held. Destination first: the object
    // must never appear to stop existing, so the fact that says "it is here"
    // is published before the one that says "it left there".
    CommitSource commit_source = CommitSource::UNKNOWN;
    switch (request.kind) {
        case MovementKind::MIGRATE:
            commit_source = CommitSource::MIGRATION;
            break;
        case MovementKind::REPLICATE:
            commit_source = CommitSource::REPLICATION;
            break;
    }
    destination->notify_registered(*registration, registered_id,
                                   registered_size, commit_source);
    if (source_removed) {
        source->notify_deleted(*registration, request.source_block_id,
                               size_bytes);
    }

    // Metadata callbacks run with no internal lock held.
    if (callbacks_ != nullptr) {
        if (callbacks_->add_replica) {
            auto added = callbacks_->add_replica(registration->key(),
                                                 destination->id(), size_bytes);
            if (!added) {
                LOG_EVERY_N(WARNING, 100)
                    << "Replica addition notification failed after migration, "
                       "key="
                    << registration->key() << ", tier=" << destination->id()
                    << ", error=" << added.error();
            }
        }
        if (request.kind == MovementKind::MIGRATE &&
            callbacks_->remove_replica) {
            auto removed =
                callbacks_->remove_replica(registration->key(), source->id());
            if (!removed) {
                LOG_EVERY_N(WARNING, 100)
                    << "Replica removal notification failed after migration, "
                       "key="
                    << registration->key() << ", tier=" << source->id()
                    << ", error=" << removed.error();
            }
        }
    }

    if (movement_observer_) movement_observer_(source->id(), destination->id());
    std::lock_guard<std::mutex> lock(stats_mu_);
    ++stats_.succeeded;
    return {};
}

std::vector<tl::expected<void, ErrorCode>> MigrationEngine::execute_batch(
    const std::vector<MovementRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(requests.size());
    for (const MovementRequest& request : requests) {
        // Independently. A batch is a scheduling unit, not a transaction:
        // these are separate objects on separate blocks, and rolling one back
        // because another failed would undo work that is already correct.
        results.push_back(execute(request));
    }
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        for (uint32_t retry = 0; !results[i] && retry < scheduler_.retry_limit;
             ++retry) {
            const ErrorCode error = results[i].error();
            // No retry for stale identities, invalid configuration or file
            // errors. The source and registration are revalidated by Execute
            // on every retry, and previously successful batch items stay put.
            if (error != ErrorCode::NO_AVAILABLE_HANDLE &&
                error != ErrorCode::TRANSFER_FAIL &&
                error != ErrorCode::RPC_FAIL) {
                break;
            }
            auto backoff = scheduler_.retry_backoff;
            if (request.deadline.has_value()) {
                const auto now = clock_->now();
                if (now >= *request.deadline) break;
                backoff = std::min(
                    backoff,
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        *request.deadline - now));
            }
            {
                std::unique_lock<std::mutex> lock(queue_mu_);
                if (stopped_) break;
                // Stop wakes the backoff immediately instead of waiting for
                // an operator-configured interval to elapse during shutdown.
                if (queue_cv_.wait_for(lock, backoff,
                                       [this] { return stopped_; })) {
                    break;
                }
            }
            if (request.deadline.has_value() &&
                clock_->now() >= *request.deadline) {
                break;
            }
            {
                std::lock_guard<std::mutex> lock(stats_mu_);
                ++stats_.retries;
            }
            results[i] = execute(request);
        }
        // A stale proposal is expected when another operation moved the block.
        if (!results[i] && results[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG_EVERY_N(ERROR, 100)
                << "Migration failed, key=" << request.key
                << ", source=" << request.source_tiler
                << ", destination=" << request.destination_tiler
                << ", bytes=" << request.length
                << ", error=" << results[i].error();
        }
    }
    return results;
}

bool MigrationEngine::enqueue(MovementRequest request, MovementLease lease) {
    const Clock::time_point now = clock_->now();
    {
        std::lock_guard<std::mutex> lock(queue_mu_);
        if (stopped_) return false;  // ~MovementLease settles it
        if (scheduler_.max_queued_requests > 0 &&
            queued_total_ >= scheduler_.max_queued_requests) {
            std::lock_guard<std::mutex> stats_lock(stats_mu_);
            ++stats_.submissions_rejected;
            return false;
        }

        auto [it, inserted] = routes_.try_emplace(request.route);
        if (inserted) {
            it->second.route = request.route;
            route_order_.push_back(request.route);
        }
        it->second.queued_bytes += request.length;
        it->second.items.push_back(
            QueuedMovement{std::move(request), std::move(lease), now});
        ++queued_total_;
    }
    queue_cv_.notify_one();
    return true;
}

bool MigrationEngine::ready_locked_(const RouteQueue& queue,
                                    Clock::time_point now,
                                    const char** reason) const {
    if (queue.items.empty()) return false;
    if (queue.items.size() >= scheduler_.max_batch_items) {
        *reason = "items";
        return true;
    }
    if (queue.queued_bytes >= scheduler_.max_batch_bytes) {
        *reason = "bytes";
        return true;
    }
    // From the oldest request's arrival, so a route that sees one request
    // every few seconds still runs it on time instead of waiting for company.
    if (now - queue.items.front().queued_at >= scheduler_.max_batch_delay) {
        *reason = "delay";
        return true;
    }
    return false;
}

bool MigrationEngine::admissible_locked_(const RouteQueue& queue) const {
    if (queue.inflight >= scheduler_.max_inflight_per_route) return false;
    auto device = device_inflight_.find(queue.route.destination_tiler);
    const size_t on_device =
        device == device_inflight_.end() ? 0 : device->second;
    return on_device < scheduler_.max_inflight_per_device;
}

MigrationEngine::RouteQueue* MigrationEngine::select_route_locked_(
    Clock::time_point now, const char** reason) {
    // Two passes: foreground first, then background. A warm-up batch must
    // never delay reclamation a writer is blocked on, and a single ordering
    // that mixed them would do exactly that whenever the warm-up route
    // happened to be next in the rotation.
    for (int pass = 0; pass < 2; ++pass) {
        const MovementPriority wanted = pass == 0
                                            ? MovementPriority::FOREGROUND
                                            : MovementPriority::BACKGROUND;
        // Round-robin from where the last selection stopped, so a busy route
        // cannot hold every worker while its neighbours wait.
        for (size_t step = 0; step < route_order_.size(); ++step) {
            const size_t index = (next_route_ + step) % route_order_.size();
            auto found = routes_.find(route_order_[index]);
            if (found == routes_.end()) continue;
            RouteQueue& queue = found->second;
            if (queue.items.empty()) continue;
            if (queue.items.front().request.priority != wanted) continue;
            if (!ready_locked_(queue, now, reason)) continue;
            if (!admissible_locked_(queue)) continue;
            next_route_ = (index + 1) % route_order_.size();
            return &queue;
        }
    }
    return nullptr;
}

size_t MigrationEngine::run_once() {
    std::vector<MovementRequest> batch;
    std::vector<MovementLease> leases;
    UUID device{0, 0};
    MovementRoute route;

    {
        std::unique_lock<std::mutex> lock(queue_mu_);
        const char* reason = "";
        RouteQueue* queue = nullptr;
        for (;;) {
            if (stopped_) return 0;
            queue = select_route_locked_(clock_->now(), &reason);
            if (queue != nullptr) break;
            // A route may be waiting only on its delay, so this cannot block
            // forever on the condition variable alone.
            queue_cv_.wait_for(lock, scheduler_.max_batch_delay);
        }

        route = queue->route;
        device = route.destination_tiler;
        size_t bytes = 0;
        while (!queue->items.empty() &&
               batch.size() < scheduler_.max_batch_items &&
               (bytes == 0 || bytes < scheduler_.max_batch_bytes)) {
            QueuedMovement item = std::move(queue->items.front());
            queue->items.pop_front();
            queue->queued_bytes -=
                std::min(queue->queued_bytes, item.request.length);
            --queued_total_;
            bytes += item.request.length;
            batch.push_back(std::move(item.request));
            leases.push_back(std::move(item.lease));
        }
        running_total_ += batch.size();
        ++queue->inflight;
        ++device_inflight_[device];

        std::lock_guard<std::mutex> stats_lock(stats_mu_);
        ++stats_.batches;
        if (std::string_view(reason) == "items") {
            ++stats_.batches_by_items;
        } else if (std::string_view(reason) == "bytes") {
            ++stats_.batches_by_bytes;
        } else {
            ++stats_.batches_by_delay;
        }
    }

    const std::vector<tl::expected<void, ErrorCode>> results =
        execute_batch(batch);

    {
        std::lock_guard<std::mutex> lock(queue_mu_);
        auto found = routes_.find(route);
        if (found != routes_.end() && found->second.inflight > 0) {
            --found->second.inflight;
        }
        auto on_device = device_inflight_.find(device);
        if (on_device != device_inflight_.end() && on_device->second > 0) {
            --on_device->second;
        }
    }
    queue_cv_.notify_all();

    // Settled here, after the outcome is known, so the tracker records whether
    // the block actually moved. Every path through this function reaches this
    // loop; a lease that escaped it would wedge its key's dedup slot forever.
    for (size_t i = 0; i < leases.size(); ++i) {
        leases[i].settle(i < results.size() && results[i].has_value());
    }
    {
        std::lock_guard<std::mutex> lock(queue_mu_);
        running_total_ -= batch.size();
    }
    queue_cv_.notify_all();
    return batch.size();
}

void MigrationEngine::stop() {
    std::vector<MovementLease> abandoned;
    {
        std::lock_guard<std::mutex> lock(queue_mu_);
        if (stopped_) return;
        stopped_ = true;
        for (auto& [route, queue] : routes_) {
            for (auto& item : queue.items) {
                abandoned.push_back(std::move(item.lease));
            }
            queue.items.clear();
            queue.queued_bytes = 0;
        }
        queued_total_ = 0;
    }
    queue_cv_.notify_all();
    // Discarding a queue is an exit path like any other: these movements never
    // happened, and saying so is what lets those keys be proposed again after
    // a restart rather than looking permanently in flight.
    for (MovementLease& lease : abandoned) lease.settle(false);
}

bool MigrationEngine::is_stopped() const {
    std::lock_guard<std::mutex> lock(queue_mu_);
    return stopped_;
}

std::vector<RouteStats> MigrationEngine::routes() const {
    const Clock::time_point now = clock_->now();
    std::vector<RouteStats> stats;
    std::lock_guard<std::mutex> lock(queue_mu_);
    stats.reserve(routes_.size());
    for (const auto& [route, queue] : routes_) {
        RouteStats entry;
        entry.route = route;
        entry.label = ToLabel(route);
        entry.queued_items = queue.items.size();
        entry.queued_bytes = queue.queued_bytes;
        entry.inflight = queue.inflight;
        if (!queue.items.empty()) {
            entry.oldest_age =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    now - queue.items.front().queued_at);
        }
        stats.push_back(std::move(entry));
    }
    return stats;
}

size_t MigrationEngine::outstanding_count() const {
    std::lock_guard<std::mutex> lock(queue_mu_);
    return queued_total_ + running_total_;
}

size_t MigrationEngine::queued_count() const {
    std::lock_guard<std::mutex> lock(queue_mu_);
    return queued_total_;
}

tl::expected<void, ErrorCode> ValidateMigrationSchedulerConfig(
    const MigrationSchedulerConfig& config) {
    if (config.max_batch_items == 0 || config.max_batch_bytes == 0) {
        LOG(ERROR) << "migration.max_batch_items and max_batch_bytes must be "
                      "greater than zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.max_batch_delay <= std::chrono::milliseconds::zero()) {
        LOG(ERROR) << "migration.max_batch_delay_ms must be greater than zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.max_inflight_per_route == 0 ||
        config.max_inflight_per_device == 0) {
        LOG(ERROR) << "migration inflight quotas must be greater than zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.retry_backoff < std::chrono::milliseconds::zero()) {
        LOG(ERROR) << "migration.retry_backoff_ms must not be negative";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

MigrationStats MigrationEngine::stats() const {
    std::lock_guard<std::mutex> lock(stats_mu_);
    return stats_;
}

}  // namespace mooncake
