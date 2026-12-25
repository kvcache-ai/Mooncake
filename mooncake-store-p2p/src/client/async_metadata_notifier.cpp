#include "client/async_metadata_notifier.h"

#include <glog/logging.h>

#include <algorithm>
#include <exception>
#include <utility>

namespace mooncake {

AsyncMetadataNotifier::AsyncMetadataNotifier(P2PMasterClient& master_client,
                                             const UUID& client_id,
                                             size_t sender_thread_count,
                                             size_t max_batch_size,
                                             size_t queue_capacity,
                                             SyncFailureCallback failure_cb)
    : master_client_(master_client),
      client_id_(client_id),
      sender_thread_count_(sender_thread_count),
      max_batch_size_(max_batch_size),
      batch_buffers_(sender_thread_count),
      failure_cb_(std::move(failure_cb)) {
    const size_t min_queue_capacity = max_batch_size_ * sender_thread_count_;
    const size_t total_cap = std::max(queue_capacity, min_queue_capacity);
    const size_t per_shard = total_cap / sender_thread_count_;

    shards_.reserve(sender_thread_count_);
    for (size_t i = 0; i < sender_thread_count_; ++i) {
        auto shard = std::make_unique<SenderShard>();
        shard->capacity = per_shard;
        shard->normal_reserved = per_shard / 4;
        shard->slots.resize(per_shard);
        shard->free_stack.reserve(per_shard);
        for (size_t j = 0; j < per_shard; ++j) {
            shard->free_stack.push_back(j);
        }
        shards_.push_back(std::move(shard));
        batch_buffers_[i].resize(max_batch_size_);
    }
}

AsyncMetadataNotifier::~AsyncMetadataNotifier() { stop(); }

ErrorCode AsyncMetadataNotifier::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        VLOG(1) << "AsyncMetadataNotifier already running, skip starting";
        return ErrorCode::OK;
    }

    for (auto& shard : shards_) {
        reset_shard_(*shard);
    }

    LOG(INFO) << "AsyncMetadataNotifier starting with " << sender_thread_count_
              << " sender shards, max_batch_size=" << max_batch_size_;

    for (size_t i = 0; i < sender_thread_count_; ++i) {
        auto error = start_sender_thread_(i);
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "AsyncMetadataNotifier startup failed, shard=" << i
                       << ", error=" << error << "; stopping started senders";
            stop(/*drop_pending=*/true);
            return error;
        }
    }
    return ErrorCode::OK;
}

ErrorCode AsyncMetadataNotifier::start_sender_thread_(size_t shard_idx) {
    try {
        shards_[shard_idx]->sender_thread = std::thread(
            &AsyncMetadataNotifier::sender_thread_main_, this, shard_idx);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start metadata sender, shard=" << shard_idx
                   << ", what=" << e.what()
                   << ", error=" << ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG(ERROR)
            << "Failed to start metadata sender: unknown exception, shard="
            << shard_idx << ", error=" << ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::INTERNAL_ERROR;
}

void AsyncMetadataNotifier::sender_thread_main_(size_t shard_idx) {
    try {
        sender_loop_(shard_idx);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Metadata sender failed, shard=" << shard_idx
                   << ", what=" << e.what();
    } catch (...) {
        LOG(ERROR) << "Metadata sender failed with unknown exception, shard="
                   << shard_idx;
    }
}

void AsyncMetadataNotifier::stop(bool drop_pending) {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) {
        return;  // not running
    }

    if (drop_pending) {
        drop_on_stop_.store(true, std::memory_order_release);
    }

    // Wake all sender threads (both shard CVs and stop CV for retry sleeps)
    {
        std::lock_guard<std::mutex> lk{stop_mutex_};
        stop_cv_.notify_all();
    }
    for (auto& shard : shards_) {
        shard->sender_cv.notify_all();
        shard->producer_cv.notify_all();
    }
    for (auto& shard : shards_) {
        if (shard->sender_thread.joinable()) {
            shard->sender_thread.join();
        }
    }

    // Clear all queues so next start() begins clean.
    for (auto& shard : shards_) {
        reset_shard_(*shard);
    }
    drop_on_stop_.store(false, std::memory_order_release);
    consecutive_rpc_failures_.store(0, std::memory_order_release);

    LOG(INFO) << "AsyncMetadataNotifier stopped";
}

void AsyncMetadataNotifier::reset_shard_(SenderShard& shard) {
    std::lock_guard<std::mutex> lock(shard.mutex);
    if (!shard.is_empty()) {
        LOG(WARNING) << "AsyncMetadataNotifier: discarding "
                     << shard.normal_count << " normal + "
                     << shard.recovery_count << " recovery pending ops";
    }
    shard.normal_head = shard.normal_tail = INVALID_IDX;
    shard.normal_count = 0;
    shard.recovery_head = shard.recovery_tail = INVALID_IDX;
    shard.recovery_count = 0;
    shard.recovery_in_flight = 0;
    shard.free_stack.clear();
    for (size_t i = 0; i < shard.capacity; ++i) {
        shard.slots[i] = Slot{};
        shard.free_stack.push_back(i);
    }
    shard.coalesce_index.clear();
}

// ============================================================================
// Enqueue
// ============================================================================

tl::expected<void, ErrorCode> AsyncMetadataNotifier::enqueue_add(
    std::string_view key, const UUID& segment_id, size_t size) {
    PendingOp op;
    op.type = PendingOp::ADD;
    op.key = key;  // copy string
    op.segment_id = segment_id;
    op.size = size;
    return do_enqueue_(std::move(op), /*is_recovery=*/false);
}

tl::expected<void, ErrorCode> AsyncMetadataNotifier::enqueue_remove(
    std::string_view key, const UUID& segment_id) {
    PendingOp op;
    op.type = PendingOp::REMOVE;
    op.key = key;  // copy string
    op.segment_id = segment_id;
    return do_enqueue_(std::move(op), /*is_recovery=*/false);
}

tl::expected<void, ErrorCode> AsyncMetadataNotifier::enqueue_recovery_add(
    std::string_view key, const UUID& segment_id, size_t size) {
    PendingOp op;
    op.type = PendingOp::ADD;
    op.key = key;  // copy string
    op.segment_id = segment_id;
    op.size = size;
    return do_enqueue_(std::move(op), /*is_recovery=*/true);
}

tl::expected<void, ErrorCode> AsyncMetadataNotifier::do_enqueue_(
    PendingOp&& op, bool is_recovery) {
    if (!running_.load(std::memory_order_acquire)) {
        LOG(WARNING)
            << "AsyncMetadataNotifier has stopped, fail to enqueue key="
            << op.key << ", error=" << ErrorCode::ASYNC_ENQUEUE_FAILED;
        return tl::unexpected(ErrorCode::ASYNC_ENQUEUE_FAILED);
    }

    const size_t shard_idx =
        std::hash<std::string>{}(op.key) % sender_thread_count_;
    auto& shard = *shards_[shard_idx];

    std::unique_lock<std::mutex> lock(shard.mutex);

    // 1. Handle full pool
    if (is_recovery ? shard.is_full_for_recovery() : shard.is_full()) {
        if (is_recovery) {
            // Recovery: non-blocking, caller retries with sleep
            return tl::unexpected(ErrorCode::ASYNC_ENQUEUE_FAILED);
        }
        // Normal: block until space available
        bool ok = shard.producer_cv.wait_for(lock, ENQUEUE_TIMEOUT, [&] {
            return !shard.is_full() ||
                   !running_.load(std::memory_order_relaxed);
        });
        if (!ok || !running_.load(std::memory_order_relaxed)) {
            LOG(WARNING) << "AsyncMetadataNotifier: enqueue timeout/shutdown"
                         << ", key=" << op.key
                         << ", error=" << ErrorCode::ASYNC_ENQUEUE_FAILED;
            return tl::unexpected(ErrorCode::ASYNC_ENQUEUE_FAILED);
        }
    }

    // 2. Coalescing: check for existing pending op
    CoalesceKey ck{op.key, op.segment_id};
    auto [ci, inserted] = shard.coalesce_index.emplace(ck, CoalesceEntry{});
    auto& entry = ci->second;

    // 2a. Duplicate same-type op already pending — treat as success, skip
    if (op.type == PendingOp::ADD && entry.add_idx != INVALID_IDX) {
        return {};
    }
    if (op.type == PendingOp::REMOVE && entry.remove_idx != INVALID_IDX) {
        return {};
    }

    // 2b. Opposite-type op pending — cancel it
    if (op.type == PendingOp::ADD && entry.remove_idx != INVALID_IDX) {
        // Cancel the pending REMOVE, don't insert this ADD
        size_t cancel_idx = entry.remove_idx;
        bool was_recovery = shard.slots[cancel_idx].is_recovery;
        shard.unlink(cancel_idx);
        shard.free_slot(cancel_idx);
        entry.remove_idx = INVALID_IDX;
        shard.coalesce_index.erase(ci);
        lock.unlock();
        shard.producer_cv.notify_one();
        if (was_recovery) shard.recovery_drain_cv.notify_all();
        return {};
    }
    if (op.type == PendingOp::REMOVE && entry.add_idx != INVALID_IDX) {
        // Cancel the pending ADD, don't insert this REMOVE
        size_t cancel_idx = entry.add_idx;
        bool was_recovery = shard.slots[cancel_idx].is_recovery;
        shard.unlink(cancel_idx);
        shard.free_slot(cancel_idx);
        entry.add_idx = INVALID_IDX;
        shard.coalesce_index.erase(ci);
        lock.unlock();
        shard.producer_cv.notify_one();
        if (was_recovery) shard.recovery_drain_cv.notify_all();
        return {};
    }

    // 3. No coalescing: alloc slot, write data, link to tail
    size_t idx = shard.alloc_slot();
    shard.slots[idx].op = std::move(op);
    shard.link_tail(idx, is_recovery);

    if (shard.slots[idx].op.type == PendingOp::ADD) {
        entry.add_idx = idx;
    } else {
        entry.remove_idx = idx;
    }

    lock.unlock();
    shard.sender_cv.notify_one();
    return {};
}

// ============================================================================
// Sender
// ============================================================================

void AsyncMetadataNotifier::sender_loop_(size_t shard_idx) {
    auto& shard = *shards_[shard_idx];
    auto& batch = batch_buffers_[shard_idx];

    while (true) {
        if (running_.load(std::memory_order_acquire) && is_paused()) {
            std::unique_lock<std::mutex> lock(shard.mutex);
            shard.sender_cv.wait_for(lock, CIRCUIT_BREAKER_COOLDOWN, [&] {
                return !running_.load(std::memory_order_relaxed) ||
                       !is_paused();
            });
        }

        auto [n, recovery_n] = collect_batch_(shard, batch);

        if (n == 0) {
            if (!running_.load(std::memory_order_acquire)) break;
            continue;
        }

        send_batch_(batch, n);

        // Decrement recovery_in_flight after the batch is actually sent.
        // Notify WaitForRecoveryDrain when all recovery ops are drained.
        if (recovery_n > 0) {
            std::lock_guard<std::mutex> lk(shard.mutex);
            shard.recovery_in_flight -= recovery_n;
            if (shard.recovery_in_flight == 0 && shard.recovery_count == 0) {
                shard.recovery_drain_cv.notify_all();
            }
        }
    }
}

std::pair<size_t, size_t> AsyncMetadataNotifier::collect_batch_(
    SenderShard& shard, std::vector<PendingOp>& batch_out) {
    std::unique_lock<std::mutex> lock(shard.mutex);

    shard.sender_cv.wait_for(lock, BATCH_TIMEOUT, [&] {
        return !shard.is_empty() || !running_.load(std::memory_order_relaxed);
    });

    // drop mode: don't collect any more batches — let the sender exit cleanly
    if (drop_on_stop_.load(std::memory_order_relaxed)) {
        return {0, 0};
    }

    // Phase 1: collect from normal queue (high priority)
    size_t collected =
        collect_from_list_(shard, batch_out, 0, max_batch_size_, false);
    // Phase 2: fill remaining from recovery queue (low priority)
    size_t remaining = max_batch_size_ - collected;
    size_t recovery_collected = 0;
    if (remaining > 0) {
        recovery_collected =
            collect_from_list_(shard, batch_out, collected, remaining, true);
        collected += recovery_collected;
    }

    if (collected > 0) {
        if (recovery_collected > 0) {
            shard.recovery_in_flight += recovery_collected;
        }
        lock.unlock();
        shard.producer_cv.notify_all();
    }

    return {collected, recovery_collected};
}

size_t AsyncMetadataNotifier::collect_from_list_(
    SenderShard& shard, std::vector<PendingOp>& batch_out, size_t offset,
    size_t max_count, bool from_recovery) {
    auto& head = from_recovery ? shard.recovery_head : shard.normal_head;
    auto& count = from_recovery ? shard.recovery_count : shard.normal_count;

    size_t collected = 0;
    while (count > 0 && collected < max_count) {
        size_t idx = head;
        auto& slot = shard.slots[idx];

        // Remove from coalesce index
        CoalesceKey ck{slot.op.key, slot.op.segment_id};
        auto ci = shard.coalesce_index.find(ck);
        if (ci != shard.coalesce_index.end()) {
            if (slot.op.type == PendingOp::ADD) {
                ci->second.add_idx = INVALID_IDX;
            } else {
                ci->second.remove_idx = INVALID_IDX;
            }
            if (ci->second.add_idx == INVALID_IDX &&
                ci->second.remove_idx == INVALID_IDX) {
                shard.coalesce_index.erase(ci);
            }
        }

        batch_out[offset + collected] = std::move(slot.op);
        shard.unlink(idx);
        shard.free_slot(idx);
        collected++;
    }
    return collected;
}

void AsyncMetadataNotifier::send_batch_(std::vector<PendingOp>& batch,
                                        size_t count) {
    P2PBatchSyncRoutesRequest req;
    req.client_id = client_id_;

    req.publish_operations.reserve(count);
    req.withdraw_operations.reserve(count);

    for (size_t i = 0; i < count; ++i) {
        auto& op = batch[i];
        if (op.type == PendingOp::ADD) {
            req.publish_operations.push_back(P2PPublishRouteOperation{
                .key = op.key,
                .object_size = op.size,
                .segment_id = op.segment_id,
            });
        } else {
            req.withdraw_operations.push_back(P2PWithdrawRouteOperation{
                .key = op.key,
                .segment_id = op.segment_id,
            });
        }
    }

    for (int attempt = 0; attempt < MAX_RETRY_COUNT; ++attempt) {
        auto result = master_client_.batch_sync_routes(req);
        if (result.has_value()) {
            record_success_();
            auto& resp = result.value();
            for (size_t i = 0; i < resp.publish_results.size(); ++i) {
                auto ec = resp.publish_results[i];
                if (ec != ErrorCode::OK &&
                    ec != ErrorCode::REPLICA_ALREADY_EXISTS) {
                    LOG(WARNING) << "BatchSyncRoutes PUBLISH key="
                                 << req.publish_operations[i].key
                                 << " failed: " << ToString(ec);
                    if (failure_cb_) {
                        failure_cb_(req.publish_operations[i].key,
                                    req.publish_operations[i].segment_id, ec);
                    }
                }
            }
            for (size_t i = 0; i < resp.withdraw_results.size(); ++i) {
                if (resp.withdraw_results[i] != ErrorCode::OK) {
                    LOG(WARNING)
                        << "BatchSyncRoutes WITHDRAW key="
                        << req.withdraw_operations[i].key
                        << " failed: " << ToString(resp.withdraw_results[i]);
                }
            }
            return;
        }
        LOG(WARNING) << "BatchSyncRoutes attempt " << attempt
                     << " failed: " << ToString(result.error());
        if (attempt < MAX_RETRY_COUNT - 1) {
            // Use CV wait instead of sleep so stop() can interrupt promptly
            auto backoff = std::chrono::milliseconds(100 * (1 << attempt));
            std::unique_lock<std::mutex> lk{stop_mutex_};
            if (stop_cv_.wait_for(lk, backoff, [&] {
                    return !running_.load(std::memory_order_relaxed);
                })) {
                // Stop requested — abort retry, drop this batch
                break;
            }
        }
    }
    record_failure_();
    LOG(ERROR) << "BatchSyncRoutes failed after " << MAX_RETRY_COUNT
               << " attempts, dropping " << count << " metadata notifications";
    // Transport/RPC failures usually mean Master is unreachable or failing
    // over. Drop only the metadata notification; keep local replicas so HA
    // recovery can rebuild the Master's route view from current local state.
}

void AsyncMetadataNotifier::record_success_() {
    int32_t prev =
        consecutive_rpc_failures_.exchange(0, std::memory_order_acq_rel);
    if (prev < 0) {
        LOG(INFO) << "AsyncMetadataNotifier: circuit breaker closed";
    }
}

void AsyncMetadataNotifier::record_failure_() {
    int32_t old_val = consecutive_rpc_failures_.load(std::memory_order_acquire);
    while (true) {
        if (old_val < 0) return;  // already paused, nothing to do
        int32_t new_val = old_val + 1;
        if (new_val >= CIRCUIT_BREAKER_THRESHOLD) {
            new_val = -new_val;  // flip to paused
        }
        if (consecutive_rpc_failures_.compare_exchange_weak(
                old_val, new_val, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            if (new_val < 0) {
                LOG(ERROR)
                    << "AsyncMetadataNotifier: circuit breaker OPEN after "
                    << -new_val << " consecutive failures";
            }
            return;
        }
        // old_val updated by CAS, retry
    }
}

bool AsyncMetadataNotifier::wait_for_recovery_drain(
    const std::function<bool()>& abort_fn, std::chrono::milliseconds timeout) {
    auto deadline = std::chrono::steady_clock::now() + timeout;

    // Wait for each shard's recovery queue to drain independently.
    for (size_t i = 0; i < sender_thread_count_; ++i) {
        auto& shard = *shards_[i];
        std::unique_lock<std::mutex> lock(shard.mutex);
        while (shard.recovery_count > 0 || shard.recovery_in_flight > 0) {
            if (abort_fn && abort_fn()) return false;

            auto remaining = deadline - std::chrono::steady_clock::now();
            if (remaining <= std::chrono::milliseconds::zero()) {
                LOG(WARNING) << "WaitForRecoveryDrain timed out, shard=" << i
                             << ", remaining_count=" << shard.recovery_count;
                return false;
            }

            auto wait_time = std::min(
                remaining,
                std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                    std::chrono::milliseconds(100)));
            shard.recovery_drain_cv.wait_for(lock, wait_time);
        }
    }
    return true;
}

}  // namespace mooncake
