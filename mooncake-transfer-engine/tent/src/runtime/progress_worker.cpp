// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/runtime/progress_worker.h"

#include <algorithm>
#include <chrono>
#include <map>

#include "tent/common/status.h"
#include "tent/runtime/transfer_engine_impl.h"

namespace mooncake {
namespace tent {

ProgressWorker::ProgressWorker(TransferEngineImpl* impl,
                               std::chrono::microseconds fallback_interval)
    : impl_(impl), fallback_interval_(fallback_interval) {}

ProgressWorker::~ProgressWorker() { stop(); }

void ProgressWorker::start() {
    if (running_.exchange(true, std::memory_order_acq_rel)) return;
    thread_ = std::thread(&ProgressWorker::runner, this);
}

void ProgressWorker::stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) return;
    {
        std::lock_guard<std::mutex> lk(mu_);
        // Drop pending work; outstanding batches will be reaped via the
        // user thread's freeBatch path.
        order_.clear();
        queued_.clear();
        queue_ready_ = false;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void ProgressWorker::notifyBatchMaybeReady(BatchID batch_id,
                                           bool poll_until_terminal,
                                           uint64_t generation) {
    if (!batch_id) return;
    if (!running_.load(std::memory_order_acquire)) return;
    {
        std::lock_guard<std::mutex> lk(mu_);
        if (!running_.load(std::memory_order_relaxed)) return;
        const Wake incoming{generation, poll_until_terminal,
                            !poll_until_terminal};
        auto [it, inserted] = queued_.try_emplace(batch_id, incoming);
        if (!inserted) {
            auto& wake = it->second;
            if (generation > wake.generation) {
                wake = incoming;
            } else if (generation == wake.generation) {
                wake.poll |= incoming.poll;
                wake.event |= incoming.event;
            }
            return;
        }
        order_.push_back(batch_id);
    }
    cv_.notify_one();
}

void ProgressWorker::notifyRuntimeQueueReady() {
    if (!running_.load(std::memory_order_acquire)) return;
    {
        std::lock_guard<std::mutex> lk(mu_);
        if (queue_ready_ || !running_.load(std::memory_order_relaxed)) return;
        queue_ready_ = true;
        if (!order_.empty()) return;  // a batch wake is already queued
    }
    cv_.notify_one();
}

void ProgressWorker::runner() {
    // An explicit zero disables runtime-queue scans, but must not strand a
    // transport that requires polling to produce its only completion wake.
    const auto interval = fallback_interval_.count() > 0
                              ? fallback_interval_
                              : std::chrono::microseconds(50000);
    // Give an active waiter two of its longest sleep intervals to poll again.
    const auto wait_retry = std::min(interval, 2 * nextPollDelay(UINT64_MAX));
    using Clock = std::chrono::steady_clock;
    // Compare in microseconds before converting a large configured delay
    // to clock ticks. A wrapped deadline would rearm inside the same pass.
    auto after = [](Clock::time_point now, std::chrono::microseconds delay) {
        auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
            Clock::time_point::max() - now);
        return delay >= remaining ? Clock::time_point::max() : now + delay;
    };
    auto next_fallback = after(Clock::now(), interval);

    // Only this thread owns the timers. A notification racing a terminal
    // poll stays in queued_ and arms a fresh timer when it is consumed.
    using Deadlines = std::multimap<Clock::time_point, BatchID>;
    struct Retry {
        uint64_t generation;
        std::chrono::microseconds delay;
        Deadlines::iterator deadline;
    };
    Deadlines deadlines;
    std::unordered_map<BatchID, Retry> polling;
    struct Step {
        bool queue_ready{false};
        bool terminal{false};
        uint64_t covered_generation{0};
    };
    auto progress = [&](BatchID id, bool timed) {
        Step step;
        Wake wake;
        std::unique_lock<std::recursive_mutex> lk(impl_->progressLockFor(id));
        auto it = polling.find(id);
        if (timed) {
            wake.generation = it->second.generation;
        } else {
            // Coalesce the owner's wakes until all appends are published.
            // Lock order is always engine first, then the wake mutex.
            std::lock_guard<std::mutex> guard(mu_);
            if (!running_.load(std::memory_order_relaxed)) return step;
            order_.pop_front();
            wake = queued_.extract(id).mapped();
            step.queue_ready = queue_ready_ || wake.event;
            queue_ready_ = false;
        }
        std::chrono::microseconds delay{0};
        if (it != polling.end()) {
            const auto& retry = it->second;
            if (wake.generation < retry.generation) return step;
            // A new submit resets the backoff. An ordinary event for the
            // same batch must not drop a different transport's poll request.
            if (wake.generation == retry.generation) {
                if (!wake.poll) delay = retry.delay;
                wake.poll = true;
            }
            deadlines.erase(retry.deadline);
            polling.erase(it);
        }

        const auto action = impl_->prepareWorkerPoll(id, wake.generation,
                                                     wake.poll && !wake.event);
        if (action == TransferEngineImpl::WorkerPoll::Stale) return step;
        const bool covered =
            action == TransferEngineImpl::WorkerPoll::RecentWait;
        bool failed = false;
        if (!covered) {
            TransferStatus status{PENDING, 0};
            auto result = impl_->progressBatch(id, status);
            failed = !result.ok();
            step.terminal = !failed && status.s != PENDING;
            if (step.terminal || !wake.poll ||
                (failed && !impl_->isBatchAlive(id)))
                return step;
        }
        // An error may leave some owners unvisited. Let a simultaneous
        // queue sweep check them even if this batch needs another retry.
        if (!failed) step.covered_generation = wake.generation;
        lk.unlock();

        // Short copies can finish well before a queue sweep. Back off per
        // batch up to that interval. Don't accelerate transport errors.
        if (covered)
            delay = wait_retry;
        else if (failed || delay >= interval - delay)
            delay = interval;
        else if (delay.count())
            delay *= 2;
        else
            delay = std::min(std::chrono::microseconds(50), interval);
        auto deadline = deadlines.emplace(after(Clock::now(), delay), id);
        // Restart at the short delay if an active waiter stopped polling.
        if (covered) delay = {};
        polling.emplace(id, Retry{wake.generation, delay, deadline});
        return step;
    };
    while (true) {
        BatchID batch_id = 0;
        Step step;
        bool fallback_due = false;
        const bool sweep_queue =
            impl_->hasActiveRuntimeQueue() && fallback_interval_.count() > 0;
        {
            std::unique_lock<std::mutex> lk(mu_);
            auto ready = [&] {
                return !running_.load(std::memory_order_acquire) ||
                       queue_ready_ || !order_.empty();
            };
            if (!deadlines.empty()) {
                cv_.wait_until(
                    lk, std::min(next_fallback, deadlines.begin()->first),
                    ready);
            } else if (sweep_queue) {
                cv_.wait_until(lk, next_fallback, ready);
            } else {
                cv_.wait(lk, ready);
            }
            if (!running_.load(std::memory_order_acquire)) return;
            if (!order_.empty()) {
                batch_id = order_.front();
            } else {
                step.queue_ready = queue_ready_;
                queue_ready_ = false;
            }
        }
        const auto now = Clock::now();
        if (now >= next_fallback) {
            fallback_due = true;
            next_fallback = after(now, interval);
        }
        if (batch_id) step = progress(batch_id, false);

        // Use one cutoff. A busy event stream cannot starve retries and
        // rearmed deadlines cannot extend the current pass.
        while (!deadlines.empty() && deadlines.begin()->first <= now) {
            const auto id = deadlines.begin()->second;
            step.terminal |= progress(id, true).terminal;
        }
        // A queued submit may wake both the batch and the queue. Polling
        // the batch already refills its window. Coalesce global sweeps and
        // keep early retries local to the batch that requested them.
        if (fallback_due && sweep_queue)
            (void)impl_->progressRuntimeQueue();
        else if (step.queue_ready)
            (void)impl_->progressRuntimeQueue(batch_id,
                                              step.covered_generation);
        // A terminal retry can unblock a deferred free. Pending retries
        // must not accelerate unrelated batches' reclaim failure counters.
        if (step.queue_ready || batch_id || fallback_due || step.terminal)
            (void)impl_->lazyFreeBatch();
    }
}

}  // namespace tent
}  // namespace mooncake
