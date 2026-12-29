#include "ha/oplog/ordered_oplog_writer.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <asio/steady_timer.hpp>
#include <asio/thread_pool.hpp>
#include <async_simple/Promise.h>
#include <glog/logging.h>

#include "ha/oplog/oplog_test_failpoint.h"
#include "ha_metric_manager.h"

namespace mooncake {

namespace {

thread_local const void* current_writer_worker = nullptr;

struct WriterWorkerScope {
    const void* previous;
    explicit WriterWorkerScope(const void* current)
        : previous(current_writer_worker) {
        current_writer_worker = current;
    }
    ~WriterWorkerScope() { current_writer_worker = previous; }
};

// Wraps asio::thread_pool(0) with explicit worker threads so a partial thread
// creation failure stops the scheduler before joining already-started threads
// (standalone asio::thread_pool(n) unwinds thread_group::join() without
// stopping the scheduler).
class DurableWaitTimerPool {
   public:
    using Executor = asio::thread_pool::executor_type;
    using Timer =
        asio::basic_waitable_timer<std::chrono::steady_clock,
                                   asio::wait_traits<std::chrono::steady_clock>,
                                   Executor>;

    explicit DurableWaitTimerPool(size_t thread_count) : pool_(0) {
        threads_.reserve(thread_count);
        try {
            for (size_t i = 0; i < thread_count; ++i) {
                threads_.emplace_back([this] { pool_.attach(); });
            }
        } catch (...) {
            Stop();
            throw;
        }
    }

    ~DurableWaitTimerPool() { Stop(); }

    DurableWaitTimerPool(const DurableWaitTimerPool&) = delete;
    DurableWaitTimerPool& operator=(const DurableWaitTimerPool&) = delete;

    Executor get_executor() noexcept { return pool_.get_executor(); }

    void Stop() {
        pool_.stop();
        for (auto& thread : threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        threads_.clear();
    }

   private:
    asio::thread_pool pool_;
    std::vector<std::thread> threads_;
};

std::optional<std::chrono::steady_clock::time_point> ComputeWaitDeadline(
    std::chrono::milliseconds timeout) {
    if (timeout == std::chrono::milliseconds::max()) {
        return std::nullopt;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto max_time = std::chrono::steady_clock::time_point::max();
    if (now >= std::chrono::steady_clock::time_point{}) {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(max_time -
                                                                  now);
        if (timeout >= remaining) {
            return std::nullopt;
        }
    }
    const auto max_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::duration::max());
    if (timeout >= max_ms) {
        return std::nullopt;
    }
    return now + timeout;
}

}  // namespace

struct OrderedOpLogWriter::Impl {
    static constexpr size_t kTimerPoolThreads = 4;

    struct TimedWaiter;
    using UntimedWaiters =
        std::multimap<uint64_t, async_simple::Promise<ErrorCode>>;
    using TimedWaiters = std::multimap<uint64_t, std::shared_ptr<TimedWaiter>>;
    struct TimedWaiter {
        async_simple::Promise<ErrorCode> promise;
        // Constructed, armed, cancelled, and destroyed exclusively under mutex.
        std::optional<DurableWaitTimerPool::Timer> timer;
        // Protected by mutex; position is valid only while pending is true.
        TimedWaiters::iterator position;
        bool pending{false};
    };
    struct TakenWaiters {
        UntimedWaiters untimed;
        TimedWaiters timed;
    };

    using Clock = std::chrono::steady_clock;

    enum class SlotState {
        kPendingPrepare,
        kPreparing,
        kPrepared,
        kFailed,
    };

    struct PendingEntry {
        OpLogEntry entry;
        DurableCallback callback;
        // Entries committed together via CommitBatch share a non-zero group
        // id and must be sealed into the same batch record.
        uint64_t group{0};
        size_t estimated_bytes{0};
        Clock::time_point enqueued_at{};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        Clock::time_point committed_at{};
        Clock::time_point durable_at{};
#endif
    };

    struct InflightSlot {
        OpLogBatchRecord batch;
        std::vector<PendingEntry> entries;
        SlotState state{SlotState::kPendingPrepare};
        std::shared_ptr<void> staged;
        ErrorCode error{ErrorCode::OK};
        bool retryable{false};
        bool commit_attempted{false};
    };

    static size_t EstimateEntryBytes(const OpLogEntry& entry) noexcept {
        // Matches binary v2 per-entry framing (4B entry_len + 12B fixed fields)
        // plus raw tenant/key/payload sizes.
        return 16u + entry.tenant_id.size() + entry.object_key.size() +
               entry.payload.size();
    }

    explicit Impl(OrderedOpLogWriterConfig config, WriteBatchFn write_batch,
                  TerminalCallback terminal_callback,
                  PipelineHooks pipeline_hooks)
        : config(std::move(config)),
          write_batch(std::move(write_batch)),
          terminal_callback(std::move(terminal_callback)),
          pipeline_hooks(std::move(pipeline_hooks)) {
        if (this->config.max_entries_per_batch == 0) {
            this->config.max_entries_per_batch = 1;
        }
        if (this->config.max_inflight_batches == 0) {
            this->config.max_inflight_batches = 1;
        }
        if (this->config.batch_linger < std::chrono::milliseconds::zero()) {
            this->config.batch_linger = std::chrono::milliseconds::zero();
        }
        effective_max_pending_entries =
            std::max(this->config.max_entries_per_batch,
                     this->config.max_pending_entries);
        use_pipeline = this->config.max_inflight_batches > 1 &&
                       static_cast<bool>(this->pipeline_hooks.prepare_batch) &&
                       static_cast<bool>(this->pipeline_hooks.commit_prepared);
        if (this->config.initial_durable_prefix.last_seq == UINT64_MAX ||
            this->config.initial_durable_prefix.batch_id == UINT64_MAX) {
            accepting = false;
            last_error = ErrorCode::INVALID_PARAMS;
            return;
        }
        next_sequence_id = this->config.initial_durable_prefix.last_seq + 1;
        next_seal_batch_id = this->config.initial_durable_prefix.batch_id + 1;
    }

    void OnWaitTimeout(const std::weak_ptr<TimedWaiter>& weak_waiter) {
        WriterWorkerScope worker_scope(this);
        TestFailPoint::Wait("durable_wait_before_timeout");
        std::shared_ptr<TimedWaiter> timed_out;
        ErrorCode error = ErrorCode::PERSISTENT_FAIL;
        {
            std::lock_guard<std::mutex> lock(mutex);
            timed_out = weak_waiter.lock();
            if (stop_requested || !timed_out || !timed_out->pending) return;
            timed_out->pending = false;
            timed_out->timer.reset();
            timed_waiters.erase(timed_out->position);
            error = last_error == ErrorCode::OK ? ErrorCode::PERSISTENT_FAIL
                                                : last_error;
        }
        timed_out->promise.setValue(ErrorCode{error});
    }

    size_t CommittedAndInflightEntriesLocked() const noexcept {
        size_t total = committed_entries.size() + ready_entries.size();
        for (const auto& slot : inflight_slots) {
            total += slot->entries.size();
        }
        return total;
    }

    void PublishQueueDepths() const noexcept {
        if (runtime_owner == 0) return;
        HAMetricManager::instance().update_writer_queue_depths(
            runtime_owner, open_waiting_slots,
            CommittedAndInflightEntriesLocked(), callback_entries.size());
    }

    void NotifyAllWorkers() noexcept {
        writer_cv.notify_all();
        prepare_cv.notify_all();
        callback_cv.notify_all();
    }

    void PublishRuntime(bool activate = false) {
        if (!activate && runtime_owner == 0) return;
        HAMetricManager::WriterRuntimeSnapshot snapshot;
        snapshot.accepting = accepting;
        snapshot.retry_count = retry_count;
        snapshot.retry_delay_ms = retry_delay_ms;
        snapshot.waiting_slots = open_waiting_slots;
        snapshot.committed_queue_depth = CommittedAndInflightEntriesLocked();
        snapshot.callback_queue_depth = callback_entries.size();
        snapshot.durable_batch_id = durable_prefix.batch_id;
        snapshot.durable_sequence = durable_prefix.last_seq;
        snapshot.last_error = static_cast<int64_t>(last_error);
        snapshot.terminal_reason = terminal_reason;
        snapshot.stuck_range = stuck_range;
        if (activate) {
            runtime_owner =
                HAMetricManager::instance().activate_writer_runtime(snapshot);
        } else {
            HAMetricManager::instance().update_writer_runtime(runtime_owner,
                                                              snapshot);
        }
    }

    // The stop signal owns all still-pending waits. A later backend success
    // can advance the prefix and drain callbacks, but cannot win those waits.
    // Called under mutex, as is TakeCoveredWaiters.
    void RequestStopLocked() {
        if (stop_requested) return;
        accepting = false;
        stop_requested = true;
        stop_cv.notify_one();
        retry_delay_ms = 0;
        PublishRuntime();
    }

    bool ShouldSealCommittedEntriesLocked(Clock::time_point now) const {
        if (committed_entries.empty()) {
            return false;
        }
        if (graceful_drain ||
            config.batch_linger <= std::chrono::milliseconds::zero()) {
            return true;
        }
        if (committed_entries.size() >= config.max_entries_per_batch) {
            return true;
        }
        if (config.max_batch_bytes > 0 &&
            committed_bytes >= config.max_batch_bytes) {
            return true;
        }
        return now - committed_entries.front().enqueued_at >=
               config.batch_linger;
    }

    size_t SelectBatchCountLocked() const {
        const size_t max_n =
            std::min(committed_entries.size(), config.max_entries_per_batch);
        size_t count = 0;
        size_t bytes = 0;
        while (count < max_n) {
            const size_t entry_bytes = committed_entries[count].estimated_bytes;
            if (config.max_batch_bytes > 0 && count > 0 &&
                bytes + entry_bytes > config.max_batch_bytes) {
                break;
            }
            bytes += entry_bytes;
            ++count;
        }
        if (count == 0) {
            count = 1;
        }
        // Never split a commit group across records: if the cap lands in the
        // middle of a group, extend the seal to the end of that group. The
        // cap is a batching efficiency knob; a group's atomicity is not.
        while (count < committed_entries.size() &&
               committed_entries[count].group != 0 &&
               committed_entries[count].group ==
                   committed_entries[count - 1].group) {
            ++count;
        }
        return count;
    }

    size_t SealPipelineSlotsLocked(Clock::time_point now) {
        size_t sealed_count = 0;
        while (!stop_requested && !terminal_state.has_value() &&
               inflight_slots.size() < config.max_inflight_batches &&
               ShouldSealCommittedEntriesLocked(now)) {
            if (next_seal_batch_id == 0) {
                break;
            }
            const size_t count = SelectBatchCountLocked();
            auto slot = std::make_shared<InflightSlot>();
            slot->entries.reserve(count);
            slot->batch.batch_id = next_seal_batch_id++;
            slot->batch.entries.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                auto pending = std::move(committed_entries.front());
                committed_entries.pop_front();
                committed_bytes -= pending.estimated_bytes;
                slot->batch.entries.push_back(std::move(pending.entry));
                slot->entries.push_back(std::move(pending));
            }
            slot->batch.first_seq = slot->batch.entries.front().sequence_id;
            slot->batch.last_seq = slot->batch.entries.back().sequence_id;
            open_waiting_slots -= count;
            inflight_slots.push_back(std::move(slot));
            ++sealed_count;
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        if (sealed_count > 0) {
            HAMetricManager::instance().set_batch_record_committed_queue_depth(
                CommittedAndInflightEntriesLocked());
        }
#endif
        return sealed_count;
    }

    size_t SealCommittedEntriesIfIdle(Clock::time_point now = Clock::now()) {
        if (use_pipeline) {
            return SealPipelineSlotsLocked(now);
        }
        if (batch_busy || !ShouldSealCommittedEntriesLocked(now)) {
            return 0;
        }
        const size_t count = SelectBatchCountLocked();
        ready_entries.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            committed_bytes -= committed_entries.front().estimated_bytes;
            ready_entries.push_back(std::move(committed_entries.front()));
            committed_entries.pop_front();
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            CommittedAndInflightEntriesLocked());
#endif
        open_waiting_slots -= count;
        batch_busy = true;
        return 1;
    }

    void NotifyAfterCommit(size_t sealed_batches, bool arm_linger_timer) {
        if (use_pipeline) {
            for (size_t i = 0; i < sealed_batches; ++i) {
                prepare_cv.notify_one();
            }
            if (arm_linger_timer) {
                writer_cv.notify_one();
            }
        } else if (sealed_batches > 0 || arm_linger_timer) {
            writer_cv.notify_one();
        }
    }

    // Called with mutex held. Extracting nodes avoids allocating while
    // advancing the prefix and leaves later waiters untouched.
    TakenWaiters TakeCoveredWaiters() {
        TakenWaiters covered;
        if (stop_requested) return covered;
        auto untimed_end = untimed_waiters.upper_bound(durable_prefix.last_seq);
        for (auto it = untimed_waiters.begin(); it != untimed_end;) {
            covered.untimed.insert(untimed_waiters.extract(it++));
        }
        auto timed_end = timed_waiters.upper_bound(durable_prefix.last_seq);
        for (auto it = timed_waiters.begin(); it != timed_end;) {
            auto current = it++;
            current->second->pending = false;
            current->second->timer.reset();
            covered.timed.insert(timed_waiters.extract(current));
        }
        return covered;
    }

    TakenWaiters TakeAllWaiters() {
        TakenWaiters waiters;
        waiters.untimed.swap(untimed_waiters);
        for (auto& waiter : timed_waiters) {
            waiter.second->pending = false;
            waiter.second->timer.reset();
        }
        waiters.timed.swap(timed_waiters);
        return waiters;
    }

    // A continuation may run inline and reenter the writer, so never call
    // this while holding mutex. Merge both maps to preserve sequence order;
    // for identical sequences, untimed waiters complete before timed waiters
    // while registration order within each map is preserved.
    static void CompleteWaiters(TakenWaiters waiters, ErrorCode error) {
        auto untimed_it = waiters.untimed.begin();
        auto timed_it = waiters.timed.begin();
        while (untimed_it != waiters.untimed.end() &&
               timed_it != waiters.timed.end()) {
            if (untimed_it->first <= timed_it->first) {
                untimed_it->second.setValue(ErrorCode{error});
                ++untimed_it;
            } else {
                timed_it->second->promise.setValue(ErrorCode{error});
                ++timed_it;
            }
        }
        for (; untimed_it != waiters.untimed.end(); ++untimed_it) {
            untimed_it->second.setValue(ErrorCode{error});
        }
        for (; timed_it != waiters.timed.end(); ++timed_it) {
            timed_it->second->promise.setValue(ErrorCode{error});
        }
    }

    void EnterTerminalState(ErrorCode error,
                            OrderedOpLogWriterTerminalReason reason) {
        TerminalCallback callback;
        std::optional<OrderedOpLogWriterTerminalState> state;
        TakenWaiters waiters;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (stop_requested || terminal_state.has_value()) {
                return;
            }
            terminal_state = {
                .error = error,
                .reason = reason,
                .durable_prefix = durable_prefix,
                .occurred_at_ms = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count())};
            accepting = false;
            last_error = error;
            retry_delay_ms = 0;
            terminal_reason =
                reason == OrderedOpLogWriterTerminalReason::kRetryTimeout
                    ? "retry_timeout"
                : reason == OrderedOpLogWriterTerminalReason::kFenced
                    ? "fenced"
                    : "non_retryable_write_error";
            PublishRuntime();
            callback = terminal_callback;
            state = terminal_state;
            waiters = TakeAllWaiters();
        }
        NotifyAllWorkers();
        CompleteWaiters(std::move(waiters), error);
        if (callback) {
            callback(*state);
        }
    }

    OrderedOpLogWriterConfig config;
    WriteBatchFn write_batch;
    TerminalCallback terminal_callback;
    PipelineHooks pipeline_hooks;
    size_t effective_max_pending_entries{1024};
    bool use_pipeline{false};
    std::optional<OrderedOpLogWriterTerminalState> terminal_state;
    mutable std::mutex mutex;
    std::condition_variable writer_cv;
    std::condition_variable prepare_cv;
    std::condition_variable callback_cv;
    std::condition_variable stop_cv;  // Same mutex, only signaled at shutdown.
    bool accepting{true};
    bool running{false};
    bool stop_requested{false};
    bool graceful_drain{false};
    bool in_retry{false};
    bool callback_stop_requested{false};
    bool joining{false};
    bool joined{false};
    std::thread::id join_owner;
    ErrorCode last_error{ErrorCode::OK};
    uint64_t retry_count{0};
    uint64_t runtime_owner{0};
    uint64_t retry_delay_ms{0};
    std::string terminal_reason;
    std::optional<std::pair<uint64_t, uint64_t>> stuck_range;
    uint64_t next_reservation_id{1};
    uint64_t next_sequence_id{1};
    uint64_t next_seal_batch_id{1};
    uint64_t next_group_id{1};
    DurablePrefix durable_prefix{config.initial_durable_prefix};
    UntimedWaiters untimed_waiters;
    TimedWaiters timed_waiters;
    size_t open_waiting_slots{0};
    size_t committed_bytes{0};
    std::unordered_set<uint64_t> active_reservations;
    std::deque<PendingEntry> committed_entries;
    std::vector<PendingEntry> ready_entries;
    std::deque<std::shared_ptr<InflightSlot>> inflight_slots;
    bool batch_busy{false};
    std::deque<PendingEntry> callback_entries;
    std::vector<std::thread> prepare_threads;
    std::thread writer_thread;
    std::thread callback_thread;
    std::thread cancellation_thread;
    // Lock order: timer_pool_init_mutex -> mutex. Serializes first-time lazy
    // creation of timer_pool without holding mutex across thread startup.
    std::mutex timer_pool_init_mutex;
    std::unique_ptr<DurableWaitTimerPool> timer_pool;
};

namespace {

bool IsRetryableWriteError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED ||
           error == ErrorCode::PERSISTENT_FAIL;
}

}  // namespace

OrderedOpLogWriter::Reservation::Reservation() = default;

OrderedOpLogWriter::Reservation::Reservation(OrderedOpLogWriter* writer,
                                             uint64_t id, uint64_t slots)
    : writer_(writer), id_(id), slots_(slots) {}

OrderedOpLogWriter::Reservation::Reservation(Reservation&& other) noexcept
    : writer_(other.writer_), id_(other.id_), slots_(other.slots_) {
    other.writer_ = nullptr;
    other.id_ = 0;
    other.slots_ = 0;
}

OrderedOpLogWriter::Reservation& OrderedOpLogWriter::Reservation::operator=(
    Reservation&& other) noexcept {
    if (this != &other) {
        if (writer_ != nullptr) {
            writer_->Abort(std::move(*this));
        }
        writer_ = other.writer_;
        id_ = other.id_;
        slots_ = other.slots_;
        other.writer_ = nullptr;
        other.id_ = 0;
        other.slots_ = 0;
    }
    return *this;
}

OrderedOpLogWriter::Reservation::~Reservation() {
    if (writer_ != nullptr) {
        writer_->Abort(std::move(*this));
    }
}

OrderedOpLogWriter::PendingHandle::PendingHandle() = default;

OrderedOpLogWriter::PendingHandle::PendingHandle(uint64_t sequence_id)
    : sequence_id_(sequence_id) {}

uint64_t OrderedOpLogWriter::PendingHandle::sequence_id() const {
    return sequence_id_;
}

OrderedOpLogWriter::OrderedOpLogWriter(OrderedOpLogWriterConfig config,
                                       WriteBatchFn write_batch,
                                       TerminalCallback terminal_callback,
                                       PipelineHooks pipeline_hooks)
    : impl_(std::make_unique<Impl>(std::move(config), std::move(write_batch),
                                   std::move(terminal_callback),
                                   std::move(pipeline_hooks))) {}

void OrderedOpLogWriter::ActivateRuntimeMetrics() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->runtime_owner == 0) impl_->PublishRuntime(true);
}

OrderedOpLogWriter::~OrderedOpLogWriter() {
    CHECK(current_writer_worker != impl_.get())
        << "OrderedOpLogWriter cannot be destroyed on a writer-owned thread";
    Stop();
}

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::Reserve() {
    return ReserveBatch(1);
}

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::ReserveBatch(size_t entry_count) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->terminal_state.has_value()) {
        return tl::make_unexpected(impl_->terminal_state->error);
    }
    if (!impl_->accepting) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (entry_count == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (entry_count > impl_->config.max_entries_per_batch ||
        impl_->open_waiting_slots >
            impl_->effective_max_pending_entries - entry_count) {
        return tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    const uint64_t id = impl_->next_reservation_id++;
    impl_->active_reservations.insert(id);
    impl_->open_waiting_slots += entry_count;
    impl_->PublishQueueDepths();
    return Reservation(this, id, entry_count);
}

tl::expected<OrderedOpLogWriter::PendingHandle, ErrorCode>
OrderedOpLogWriter::Append(OpLogEntry entry, DurableCallback callback) {
    // Perform pure stateless validation, checksum, and size estimation outside
    // impl_->mutex so concurrent RPC threads do not serialize on XXH32.
    std::string reason;
    const bool valid_entry = ValidateOpLogBatchEntry(entry, &reason);
    const uint32_t checksum =
        valid_entry ? ComputeOpLogChecksum(entry.payload) : 0;
    const size_t est_bytes = valid_entry ? Impl::EstimateEntryBytes(entry) : 0;
    size_t sealed = 0;
    bool arm_linger = false;
    uint64_t sequence_id = 0;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (impl_->terminal_state.has_value()) {
            return tl::make_unexpected(impl_->terminal_state->error);
        }
        if (!impl_->accepting) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (impl_->open_waiting_slots >= impl_->effective_max_pending_entries) {
            return tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
        if (!valid_entry) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const bool was_empty = impl_->committed_entries.empty();
        entry.timestamp_ms = 0;
        entry.checksum = checksum;
        entry.prefix_hash = 0;
        entry.sequence_id = impl_->next_sequence_id++;
        sequence_id = entry.sequence_id;
        const auto now = Impl::Clock::now();
        Impl::PendingEntry pending{.entry = std::move(entry),
                                   .callback = std::move(callback),
                                   .estimated_bytes = est_bytes,
                                   .enqueued_at = now};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        pending.committed_at = now;
#endif
        ++impl_->open_waiting_slots;
        impl_->committed_bytes += est_bytes;
        impl_->committed_entries.push_back(std::move(pending));
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            impl_->CommittedAndInflightEntriesLocked());
#endif
        sealed = impl_->SealCommittedEntriesIfIdle(now);
        arm_linger =
            was_empty && !impl_->committed_entries.empty() &&
            impl_->config.batch_linger > std::chrono::milliseconds::zero() &&
            (impl_->use_pipeline ? impl_->inflight_slots.size() <
                                       impl_->config.max_inflight_batches
                                 : !impl_->batch_busy);
        impl_->PublishQueueDepths();
    }
    impl_->NotifyAfterCommit(sealed, arm_linger);
    return PendingHandle(sequence_id);
}

tl::expected<OrderedOpLogWriter::PendingHandle, ErrorCode>
OrderedOpLogWriter::Commit(Reservation&& reservation, OpLogEntry entry,
                           DurableCallback callback) {
    size_t sealed = 0;
    bool arm_linger = false;
    uint64_t sequence_id = 0;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (reservation.writer_ != this ||
            impl_->active_reservations.erase(reservation.id_) == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto reject_reservation =
            [&](ErrorCode error) -> tl::expected<PendingHandle, ErrorCode> {
            impl_->open_waiting_slots -= reservation.slots_;
            reservation.writer_ = nullptr;
            reservation.id_ = 0;
            reservation.slots_ = 0;
            impl_->PublishQueueDepths();
            return tl::make_unexpected(error);
        };
        if (reservation.slots_ != 1) {
            return reject_reservation(ErrorCode::INVALID_PARAMS);
        }
        if (impl_->terminal_state.has_value()) {
            return reject_reservation(impl_->terminal_state->error);
        }
        if (impl_->stop_requested) {
            return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        std::string reason;
        if (!ValidateOpLogBatchEntry(entry, &reason)) {
            return reject_reservation(ErrorCode::INVALID_PARAMS);
        }
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        const bool was_empty = impl_->committed_entries.empty();
        entry.timestamp_ms = 0;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        entry.prefix_hash = 0;
        entry.sequence_id = impl_->next_sequence_id++;
        sequence_id = entry.sequence_id;
        const auto now = Impl::Clock::now();
        const size_t est_bytes = Impl::EstimateEntryBytes(entry);
        Impl::PendingEntry pending{.entry = std::move(entry),
                                   .callback = std::move(callback),
                                   .estimated_bytes = est_bytes,
                                   .enqueued_at = now};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        pending.committed_at = now;
#endif
        impl_->committed_bytes += est_bytes;
        impl_->committed_entries.push_back(std::move(pending));
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            impl_->CommittedAndInflightEntriesLocked());
#endif
        sealed = impl_->SealCommittedEntriesIfIdle(now);
        arm_linger =
            was_empty && !impl_->committed_entries.empty() &&
            impl_->config.batch_linger > std::chrono::milliseconds::zero() &&
            (impl_->use_pipeline ? impl_->inflight_slots.size() <
                                       impl_->config.max_inflight_batches
                                 : !impl_->batch_busy);
        impl_->PublishQueueDepths();
    }
    impl_->NotifyAfterCommit(sealed, arm_linger);
    return PendingHandle(sequence_id);
}

tl::expected<std::vector<OrderedOpLogWriter::PendingHandle>, ErrorCode>
OrderedOpLogWriter::CommitBatch(Reservation&& reservation,
                                std::vector<OpLogEntry> entries,
                                DurableCallback callback) {
    size_t sealed = 0;
    bool arm_linger = false;
    std::vector<PendingHandle> handles;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (reservation.writer_ != this ||
            impl_->active_reservations.erase(reservation.id_) == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto reject_reservation = [&](ErrorCode error)
            -> tl::expected<std::vector<PendingHandle>, ErrorCode> {
            impl_->open_waiting_slots -= reservation.slots_;
            reservation.writer_ = nullptr;
            reservation.id_ = 0;
            reservation.slots_ = 0;
            impl_->PublishQueueDepths();
            return tl::make_unexpected(error);
        };
        if (entries.empty() || entries.size() != reservation.slots_) {
            return reject_reservation(ErrorCode::INVALID_PARAMS);
        }
        if (impl_->terminal_state.has_value()) {
            return reject_reservation(impl_->terminal_state->error);
        }
        if (impl_->stop_requested) {
            return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        for (const auto& entry : entries) {
            std::string reason;
            if (!ValidateOpLogBatchEntry(entry, &reason)) {
                return reject_reservation(ErrorCode::INVALID_PARAMS);
            }
        }
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        const bool was_empty = impl_->committed_entries.empty();
        const uint64_t group = impl_->next_group_id++;
        const auto now = Impl::Clock::now();
        handles.reserve(entries.size());
        for (auto& entry : entries) {
            entry.timestamp_ms = 0;
            entry.checksum = ComputeOpLogChecksum(entry.payload);
            entry.prefix_hash = 0;
            entry.sequence_id = impl_->next_sequence_id++;
            handles.push_back(PendingHandle(entry.sequence_id));
            const size_t est_bytes = Impl::EstimateEntryBytes(entry);
            Impl::PendingEntry pending{.entry = std::move(entry),
                                       .callback = callback,
                                       .group = group,
                                       .estimated_bytes = est_bytes,
                                       .enqueued_at = now};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
            pending.committed_at = now;
#endif
            impl_->committed_bytes += est_bytes;
            impl_->committed_entries.push_back(std::move(pending));
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            impl_->CommittedAndInflightEntriesLocked());
#endif
        sealed = impl_->SealCommittedEntriesIfIdle(now);
        arm_linger =
            was_empty && !impl_->committed_entries.empty() &&
            impl_->config.batch_linger > std::chrono::milliseconds::zero() &&
            (impl_->use_pipeline ? impl_->inflight_slots.size() <
                                       impl_->config.max_inflight_batches
                                 : !impl_->batch_busy);
        impl_->PublishQueueDepths();
    }
    impl_->NotifyAfterCommit(sealed, arm_linger);
    return handles;
}

void OrderedOpLogWriter::Abort(Reservation&& reservation) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ == this &&
        impl_->active_reservations.erase(reservation.id_) != 0) {
        impl_->open_waiting_slots -= reservation.slots_;
    }
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    impl_->PublishQueueDepths();
}

async_simple::Future<ErrorCode> OrderedOpLogWriter::AwaitDurable(
    uint64_t sequence, std::chrono::milliseconds timeout) {
    if (timeout < std::chrono::milliseconds::zero()) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode::INVALID_PARAMS);
    }
    // Declared before lock so any unused spare pool is stopped and joined
    // outside impl_->mutex.
    std::unique_ptr<DurableWaitTimerPool> spare_pool;
    std::unique_lock<std::mutex> lock(impl_->mutex);
    auto check_ready = [&]() -> std::optional<async_simple::Future<ErrorCode>> {
        if (impl_->durable_prefix.last_seq >= sequence) {
            return async_simple::makeReadyFuture<ErrorCode>(ErrorCode::OK);
        }
        if (impl_->terminal_state.has_value()) {
            return async_simple::makeReadyFuture<ErrorCode>(
                ErrorCode{impl_->terminal_state->error});
        }
        if (impl_->stop_requested) {
            return async_simple::makeReadyFuture<ErrorCode>(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (timeout == std::chrono::milliseconds::zero()) {
            return async_simple::makeReadyFuture<ErrorCode>(
                impl_->last_error == ErrorCode::OK ? ErrorCode::PERSISTENT_FAIL
                                                   : impl_->last_error);
        }
        return std::nullopt;
    };
    if (auto ready = check_ready()) {
        return std::move(*ready);
    }
    const auto deadline = ComputeWaitDeadline(timeout);
    if (!deadline.has_value()) {
        async_simple::Promise<ErrorCode> promise;
        auto future = promise.getFuture();
        impl_->untimed_waiters.emplace(sequence, std::move(promise));
        return future;
    }
    if (!impl_->timer_pool) {
        lock.unlock();
        std::lock_guard<std::mutex> init_lock(impl_->timer_pool_init_mutex);
        lock.lock();
        if (auto ready = check_ready()) {
            return std::move(*ready);
        }
        if (!impl_->timer_pool) {
            lock.unlock();
            spare_pool =
                std::make_unique<DurableWaitTimerPool>(Impl::kTimerPoolThreads);
            lock.lock();
            if (auto ready = check_ready()) {
                return std::move(*ready);
            }
            impl_->timer_pool = std::move(spare_pool);
        }
    }
    auto waiter = std::make_shared<Impl::TimedWaiter>();
    auto future = waiter->promise.getFuture();
    waiter->position = impl_->timed_waiters.emplace(sequence, waiter);
    waiter->pending = true;
    const auto unregister = [this](Impl::TimedWaiter* pending) {
        pending->pending = false;
        pending->timer.reset();
        impl_->timed_waiters.erase(pending->position);
    };
    std::unique_ptr<Impl::TimedWaiter, decltype(unregister)> registration(
        waiter.get(), unregister);
    waiter->timer.emplace(impl_->timer_pool->get_executor(), *deadline);
    waiter->timer->async_wait(
        [impl = impl_.get(), weak_waiter = std::weak_ptr<Impl::TimedWaiter>(
                                 waiter)](const asio::error_code& ec) {
            if (ec == asio::error::operation_aborted) return;
            impl->OnWaitTimeout(weak_waiter);
        });
    registration.release();
    return future;
}

bool OrderedOpLogWriter::IsRunning() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->running && !impl_->stop_requested && !impl_->terminal_state;
}

bool OrderedOpLogWriter::IsAccepting() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->accepting;
}

ErrorCode OrderedOpLogWriter::LastError() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->last_error;
}

std::optional<OrderedOpLogWriterTerminalState>
OrderedOpLogWriter::GetTerminalState() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->terminal_state;
}

void OrderedOpLogWriter::SetTerminalCallback(TerminalCallback callback) {
    std::optional<OrderedOpLogWriterTerminalState> terminal;
    TerminalCallback notify;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->terminal_callback = std::move(callback);
        notify = impl_->terminal_callback;
        terminal = impl_->terminal_state;
    }
    if (terminal && notify) {
        notify(*terminal);
    }
}

void OrderedOpLogWriter::Start() {
    std::unique_lock<std::mutex> lock(impl_->mutex);
    if (impl_->running || impl_->stop_requested) {
        return;
    }
    impl_->callback_stop_requested = false;
    impl_->running = true;
    // No writes start until all workers have been launched successfully.
    struct StartRollback {
        Impl* impl;
        std::unique_lock<std::mutex>* lock;
        bool committed{false};
        ~StartRollback() {
            if (committed) {
                return;
            }
            impl->callback_stop_requested = true;
            impl->running = false;
            std::thread callback_thread = std::move(impl->callback_thread);
            std::thread cancellation_thread =
                std::move(impl->cancellation_thread);
            std::vector<std::thread> prepare_threads =
                std::move(impl->prepare_threads);
            lock->unlock();
            impl->NotifyAllWorkers();
            impl->stop_cv.notify_one();
            for (auto& t : prepare_threads) {
                if (t.joinable()) {
                    t.join();
                }
            }
            if (callback_thread.joinable()) {
                callback_thread.join();
            }
            if (cancellation_thread.joinable()) {
                cancellation_thread.join();
            }
        }
    } rollback{impl_.get(), &lock};
    impl_->callback_thread = std::thread([this] {
        current_writer_worker = impl_.get();
        while (true) {
            Impl::PendingEntry callback_entry;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                impl_->callback_cv.wait(lock, [&] {
                    return impl_->callback_stop_requested ||
                           !impl_->callback_entries.empty();
                });
                if (impl_->callback_stop_requested &&
                    impl_->callback_entries.empty()) {
                    return;
                }
                callback_entry = std::move(impl_->callback_entries.front());
                impl_->callback_entries.pop_front();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_callback_queue_depth(
                        impl_->callback_entries.size());
#endif
                impl_->PublishQueueDepths();
            }
            if (callback_entry.callback) {
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto callback_started_at = Impl::Clock::now();
                const auto latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        callback_started_at - callback_entry.durable_at)
                        .count();
                HAMetricManager::instance()
                    .observe_batch_record_callback_latency_us(latency_us);
#endif
                callback_entry.callback(callback_entry.entry);
            }
        }
    });
    // Both the backend and a prior durable callback may be blocked during
    // RPC drain. Reserve a worker at Start so cancellation depends on neither
    // and never runs continuations on the thread signaling step-down.
    impl_->cancellation_thread = std::thread([this] {
        WriterWorkerScope worker_scope(impl_.get());
        std::unique_lock<std::mutex> lock(impl_->mutex);
        impl_->stop_cv.wait(lock, [this] {
            return impl_->stop_requested || impl_->callback_stop_requested;
        });
        if (!impl_->stop_requested) return;  // Startup rolled back.
        auto waiters = impl_->TakeAllWaiters();
        lock.unlock();
        Impl::CompleteWaiters(std::move(waiters),
                              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    });
    if (impl_->use_pipeline) {
        impl_->prepare_threads.reserve(impl_->config.max_inflight_batches);
        for (size_t w = 0; w < impl_->config.max_inflight_batches; ++w) {
            impl_->prepare_threads.emplace_back([this] {
                current_writer_worker = impl_.get();
                while (true) {
                    std::shared_ptr<Impl::InflightSlot> slot;
                    {
                        std::unique_lock<std::mutex> lock(impl_->mutex);
                        impl_->prepare_cv.wait(lock, [&] {
                            if (impl_->stop_requested ||
                                impl_->callback_stop_requested ||
                                impl_->terminal_state.has_value()) {
                                return true;
                            }
                            for (const auto& candidate :
                                 impl_->inflight_slots) {
                                if (candidate->state ==
                                    Impl::SlotState::kPendingPrepare) {
                                    return true;
                                }
                            }
                            return false;
                        });
                        if (impl_->stop_requested ||
                            impl_->callback_stop_requested ||
                            impl_->terminal_state.has_value()) {
                            return;
                        }
                        for (const auto& candidate : impl_->inflight_slots) {
                            if (candidate->state ==
                                Impl::SlotState::kPendingPrepare) {
                                candidate->state = Impl::SlotState::kPreparing;
                                slot = candidate;
                                break;
                            }
                        }
                        if (!slot) {
                            continue;
                        }
                    }

                    auto prepared =
                        impl_->pipeline_hooks.prepare_batch(slot->batch);
                    std::shared_ptr<void> orphan_to_cleanup;
                    bool wake_writer = false;
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        if (prepared) {
                            if (impl_->stop_requested ||
                                impl_->callback_stop_requested ||
                                impl_->terminal_state.has_value()) {
                                orphan_to_cleanup = std::move(*prepared);
                                slot->state = Impl::SlotState::kFailed;
                                slot->error =
                                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                                slot->retryable = false;
                            } else {
                                slot->staged = std::move(*prepared);
                                slot->error = ErrorCode::OK;
                                slot->retryable = false;
                                slot->state = Impl::SlotState::kPrepared;
                            }
                        } else {
                            slot->error = prepared.error();
                            slot->retryable =
                                IsRetryableWriteError(prepared.error());
                            slot->state = Impl::SlotState::kFailed;
                        }
                        wake_writer = !impl_->inflight_slots.empty() &&
                                      impl_->inflight_slots.front() == slot;
                    }
                    if (orphan_to_cleanup &&
                        impl_->pipeline_hooks.cleanup_prepared) {
                        impl_->pipeline_hooks.cleanup_prepared(
                            orphan_to_cleanup, /*commit_attempted=*/false);
                    }
                    if (wake_writer) {
                        impl_->writer_cv.notify_one();
                    }
                }
            });
        }
        impl_->writer_thread = std::thread([this] {
            current_writer_worker = impl_.get();
            constexpr auto kInitialRetryDelay = std::chrono::milliseconds(1);
            constexpr auto kMaxRetryDelay = std::chrono::milliseconds(1000);
            auto retry_delay = kInitialRetryDelay;
            std::optional<std::chrono::steady_clock::time_point> retry_deadline;

            auto cleanup_trailing_prepared = [&] {
                if (!impl_->pipeline_hooks.cleanup_prepared) {
                    return;
                }
                std::vector<std::pair<std::shared_ptr<void>, bool>> to_clean;
                {
                    std::lock_guard<std::mutex> lock(impl_->mutex);
                    for (auto& s : impl_->inflight_slots) {
                        if (s->staged) {
                            to_clean.emplace_back(std::move(s->staged),
                                                  s->commit_attempted);
                        }
                    }
                }
                for (const auto& [staged, attempted] : to_clean) {
                    impl_->pipeline_hooks.cleanup_prepared(staged, attempted);
                }
            };

            while (true) {
                std::shared_ptr<Impl::InflightSlot> front;
                DurablePrefix expected_prefix;
                Impl::SlotState front_state = Impl::SlotState::kPendingPrepare;
                {
                    std::unique_lock<std::mutex> lock(impl_->mutex);
                    while (true) {
                        const auto now = Impl::Clock::now();
                        const size_t sealed =
                            impl_->SealPipelineSlotsLocked(now);
                        if (sealed > 0) {
                            impl_->PublishRuntime();
                            for (size_t i = 0; i < sealed; ++i) {
                                impl_->prepare_cv.notify_one();
                            }
                        }
                        if (impl_->stop_requested ||
                            impl_->terminal_state.has_value()) {
                            return;
                        }
                        if (!impl_->inflight_slots.empty()) {
                            const auto st =
                                impl_->inflight_slots.front()->state;
                            if (st == Impl::SlotState::kPrepared ||
                                st == Impl::SlotState::kFailed) {
                                front = impl_->inflight_slots.front();
                                front_state = st;
                                expected_prefix = impl_->durable_prefix;
                                impl_->stuck_range =
                                    std::make_pair(front->batch.first_seq,
                                                   front->batch.last_seq);
                                impl_->PublishRuntime();
                                break;
                            }
                        }
                        if (impl_->inflight_slots.size() <
                                impl_->config.max_inflight_batches &&
                            !impl_->committed_entries.empty() &&
                            impl_->config.batch_linger >
                                std::chrono::milliseconds::zero()) {
                            const auto deadline =
                                impl_->committed_entries.front().enqueued_at +
                                impl_->config.batch_linger;
                            impl_->writer_cv.wait_until(lock, deadline);
                        } else {
                            impl_->writer_cv.wait(lock);
                        }
                    }
                }

                auto handle_retryable_failure = [&](ErrorCode err) -> bool {
                    std::optional<ErrorCode> timeout_error;
                    {
                        std::unique_lock<std::mutex> lock(impl_->mutex);
                        if (impl_->stop_requested) {
                            return false;
                        }
                        if (impl_->graceful_drain) {
                            impl_->RequestStopLocked();
                            lock.unlock();
                            impl_->NotifyAllWorkers();
                            return false;
                        }
                        if (!retry_deadline.has_value() &&
                            impl_->config.retry_timeout.count() > 0) {
                            retry_deadline = std::chrono::steady_clock::now() +
                                             impl_->config.retry_timeout;
                        }
                        if (retry_deadline.has_value() &&
                            std::chrono::steady_clock::now() >=
                                *retry_deadline) {
                            timeout_error = err;
                        } else {
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                            HAMetricManager::instance()
                                .inc_batch_record_retries();
#endif
                            ++impl_->retry_count;
                            impl_->in_retry = true;
                            impl_->last_error = err;
                            impl_->accepting = false;
                            impl_->retry_delay_ms = retry_delay.count();
                            impl_->PublishRuntime();
                            if (impl_->stop_requested ||
                                impl_->graceful_drain ||
                                impl_->writer_cv.wait_for(
                                    lock, retry_delay, [this] {
                                        return impl_->stop_requested ||
                                               impl_->graceful_drain;
                                    })) {
                                if (!impl_->stop_requested) {
                                    impl_->RequestStopLocked();
                                    lock.unlock();
                                    impl_->NotifyAllWorkers();
                                }
                                return false;
                            }
                        }
                    }
                    if (timeout_error.has_value()) {
                        impl_->EnterTerminalState(
                            *timeout_error,
                            OrderedOpLogWriterTerminalReason::kRetryTimeout);
                        cleanup_trailing_prepared();
                        return false;
                    }
                    retry_delay = std::min(retry_delay * 2, kMaxRetryDelay);
                    return true;
                };

                if (front_state == Impl::SlotState::kFailed) {
                    const ErrorCode err = front->error;
                    if (!front->retryable) {
                        const auto reason =
                            err == ErrorCode::ETCD_TRANSACTION_FAIL
                                ? OrderedOpLogWriterTerminalReason::kFenced
                                : OrderedOpLogWriterTerminalReason::
                                      kNonRetryableWriteError;
                        impl_->EnterTerminalState(err, reason);
                        cleanup_trailing_prepared();
                        return;
                    }
                    if (!handle_retryable_failure(err)) {
                        return;
                    }
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        front->error = ErrorCode::OK;
                        front->retryable = false;
                        front->state = Impl::SlotState::kPendingPrepare;
                    }
                    impl_->prepare_cv.notify_one();
                    continue;
                }

                // Stage 2: strictly ordered commit of front slot.
                TestFailPoint::Wait("batch_before_txn");
                {
                    std::lock_guard<std::mutex> lock(impl_->mutex);
                    front->commit_attempted = true;
                }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_started_at = Impl::Clock::now();
#endif
                const ErrorCode err = impl_->pipeline_hooks.commit_prepared(
                    front->batch, front->staged, expected_prefix);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Impl::Clock::now() - txn_started_at)
                        .count();
                HAMetricManager::instance().observe_batch_record_txn_latency_us(
                    txn_latency_us);
#endif
                if (err == ErrorCode::OK) {
                    Impl::TakenWaiters waiters;
                    size_t sealed_after = 0;
                    bool wake_callbacks = false;
                    TestFailPoint::Wait("batch_txn_succeeded_before_callback");
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    const auto durable_at = Impl::Clock::now();
                    for (const auto& entry : front->entries) {
                        HAMetricManager::instance()
                            .observe_batch_record_commit_to_durable_us(
                                std::chrono::duration_cast<
                                    std::chrono::microseconds>(
                                    durable_at - entry.committed_at)
                                    .count());
                    }
#endif
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        impl_->durable_prefix = {
                            .batch_id = front->batch.batch_id,
                            .last_seq = front->batch.last_seq};
                        waiters = impl_->TakeCoveredWaiters();
                        impl_->last_error = ErrorCode::OK;
                        impl_->in_retry = false;
                        impl_->accepting = !impl_->stop_requested;
                        impl_->retry_delay_ms = 0;
                        impl_->stuck_range.reset();
                        const bool callback_was_empty =
                            impl_->callback_entries.empty();
                        size_t pushed_callbacks = 0;
                        for (size_t i = 0; i < front->entries.size(); ++i) {
                            if (!front->entries[i].callback) {
                                continue;
                            }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                            front->entries[i].durable_at = durable_at;
#endif
                            front->entries[i].entry =
                                std::move(front->batch.entries[i]);
                            impl_->callback_entries.push_back(
                                std::move(front->entries[i]));
                            ++pushed_callbacks;
                        }
                        wake_callbacks =
                            callback_was_empty && pushed_callbacks > 0;
                        front->staged.reset();
                        impl_->inflight_slots.pop_front();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                        auto& metrics = HAMetricManager::instance();
                        metrics.inc_batch_record_durable_batches();
                        metrics.inc_batch_record_durable_entries(
                            front->batch.entries.size());
                        metrics.observe_batch_record_batch_entries(
                            front->batch.entries.size());
                        metrics.set_batch_record_last_batch_id(
                            front->batch.batch_id);
                        metrics.set_batch_record_durable_sequence(
                            front->batch.last_seq);
                        metrics.set_batch_record_callback_queue_depth(
                            impl_->callback_entries.size());
                        metrics.set_batch_record_committed_queue_depth(
                            impl_->CommittedAndInflightEntriesLocked());
#endif
                        sealed_after =
                            impl_->SealPipelineSlotsLocked(Impl::Clock::now());
                        impl_->PublishRuntime();
                    }
                    retry_delay = kInitialRetryDelay;
                    retry_deadline.reset();
                    for (size_t i = 0; i < sealed_after; ++i) {
                        impl_->prepare_cv.notify_one();
                    }
                    if (wake_callbacks) {
                        impl_->callback_cv.notify_one();
                    }
                    Impl::CompleteWaiters(std::move(waiters), ErrorCode::OK);
                    continue;
                }

                if (!IsRetryableWriteError(err)) {
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        // CommitPreparedBatch already cleaned up front if it
                        // did not win; prevent double-delete during trailing
                        // cleanup.
                        front->staged.reset();
                    }
                    const auto reason =
                        err == ErrorCode::ETCD_TRANSACTION_FAIL
                            ? OrderedOpLogWriterTerminalReason::kFenced
                            : OrderedOpLogWriterTerminalReason::
                                  kNonRetryableWriteError;
                    impl_->EnterTerminalState(err, reason);
                    cleanup_trailing_prepared();
                    return;
                }

                if (!handle_retryable_failure(err)) {
                    return;
                }
            }
        });
        rollback.committed = true;
        return;
    }
    impl_->writer_thread = std::thread([this] {
        current_writer_worker = impl_.get();
        while (true) {
            std::vector<Impl::PendingEntry> entries;
            DurablePrefix expected_prefix;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                while (!impl_->stop_requested && impl_->ready_entries.empty()) {
                    if (!impl_->batch_busy &&
                        !impl_->committed_entries.empty()) {
                        const auto now = Impl::Clock::now();
                        if (impl_->ShouldSealCommittedEntriesLocked(now)) {
                            impl_->SealCommittedEntriesIfIdle(now);
                            if (!impl_->ready_entries.empty()) {
                                break;
                            }
                        }
                        if (impl_->config.batch_linger >
                            std::chrono::milliseconds::zero()) {
                            const auto deadline =
                                impl_->committed_entries.front().enqueued_at +
                                impl_->config.batch_linger;
                            impl_->writer_cv.wait_until(lock, deadline);
                            continue;
                        }
                    }
                    impl_->writer_cv.wait(lock);
                }
                if (impl_->stop_requested && impl_->ready_entries.empty()) {
                    return;
                }
                entries = std::move(impl_->ready_entries);
                impl_->ready_entries.clear();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_committed_queue_depth(
                        impl_->CommittedAndInflightEntriesLocked());
#endif
                expected_prefix = impl_->durable_prefix;
                impl_->stuck_range =
                    std::make_pair(expected_prefix.last_seq + 1,
                                   expected_prefix.last_seq + entries.size());
                impl_->PublishRuntime();
            }

            OpLogBatchRecord batch;
            batch.batch_id = expected_prefix.batch_id + 1;
            batch.first_seq = entries.front().entry.sequence_id;
            batch.last_seq = entries.back().entry.sequence_id;
            batch.entries.reserve(entries.size());
            for (auto& entry : entries) {
                batch.entries.push_back(std::move(entry.entry));
            }

            constexpr auto kInitialRetryDelay = std::chrono::milliseconds(1);
            constexpr auto kMaxRetryDelay = std::chrono::milliseconds(1000);
            auto retry_delay = kInitialRetryDelay;
            std::optional<std::chrono::steady_clock::time_point> retry_deadline;
            bool retry_attempt = false;

            while (true) {
                TestFailPoint::Wait("batch_before_txn");
                if (retry_attempt) {
                    std::optional<ErrorCode> timeout_error;
                    {
                        std::unique_lock<std::mutex> lock(impl_->mutex);
                        if (impl_->stop_requested) {
                            return;
                        }
                        if (impl_->graceful_drain) {
                            impl_->RequestStopLocked();
                            lock.unlock();
                            impl_->NotifyAllWorkers();
                            return;
                        }
                        if (retry_deadline.has_value() &&
                            std::chrono::steady_clock::now() >=
                                *retry_deadline) {
                            timeout_error = impl_->last_error;
                        }
                    }
                    if (timeout_error.has_value()) {
                        impl_->EnterTerminalState(
                            *timeout_error,
                            OrderedOpLogWriterTerminalReason::kRetryTimeout);
                        return;
                    }
                }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_started_at = Impl::Clock::now();
#endif
                ErrorCode err = impl_->write_batch(batch, expected_prefix);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Impl::Clock::now() - txn_started_at)
                        .count();
                HAMetricManager::instance().observe_batch_record_txn_latency_us(
                    txn_latency_us);
#endif
                if (err == ErrorCode::OK) {
                    Impl::TakenWaiters waiters;
                    bool wake_callbacks = false;
                    TestFailPoint::Wait("batch_txn_succeeded_before_callback");
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    const auto durable_at = Impl::Clock::now();
                    for (const auto& entry : entries) {
                        HAMetricManager::instance()
                            .observe_batch_record_commit_to_durable_us(
                                std::chrono::duration_cast<
                                    std::chrono::microseconds>(
                                    durable_at - entry.committed_at)
                                    .count());
                    }
#endif
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        impl_->durable_prefix = {.batch_id = batch.batch_id,
                                                 .last_seq = batch.last_seq};
                        waiters = impl_->TakeCoveredWaiters();
                        impl_->last_error = ErrorCode::OK;
                        impl_->in_retry = false;
                        impl_->accepting = !impl_->stop_requested;
                        impl_->retry_delay_ms = 0;
                        impl_->stuck_range.reset();
                        const bool callback_was_empty =
                            impl_->callback_entries.empty();
                        size_t pushed_callbacks = 0;
                        for (size_t i = 0; i < entries.size(); ++i) {
                            if (!entries[i].callback) {
                                continue;
                            }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                            entries[i].durable_at = durable_at;
#endif
                            entries[i].entry = std::move(batch.entries[i]);
                            impl_->callback_entries.push_back(
                                std::move(entries[i]));
                            ++pushed_callbacks;
                        }
                        wake_callbacks =
                            callback_was_empty && pushed_callbacks > 0;
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                        auto& metrics = HAMetricManager::instance();
                        metrics.inc_batch_record_durable_batches();
                        metrics.inc_batch_record_durable_entries(
                            batch.entries.size());
                        metrics.observe_batch_record_batch_entries(
                            batch.entries.size());
                        metrics.set_batch_record_last_batch_id(batch.batch_id);
                        metrics.set_batch_record_durable_sequence(
                            batch.last_seq);
                        metrics.set_batch_record_callback_queue_depth(
                            impl_->callback_entries.size());
#endif
                        impl_->batch_busy = false;
                        impl_->SealCommittedEntriesIfIdle();
                        impl_->PublishRuntime();
                    }
                    if (wake_callbacks) {
                        impl_->callback_cv.notify_one();
                    }
                    Impl::CompleteWaiters(std::move(waiters), ErrorCode::OK);
                    break;
                }

                if (!IsRetryableWriteError(err)) {
                    const auto reason =
                        err == ErrorCode::ETCD_TRANSACTION_FAIL
                            ? OrderedOpLogWriterTerminalReason::kFenced
                            : OrderedOpLogWriterTerminalReason::
                                  kNonRetryableWriteError;
                    impl_->EnterTerminalState(err, reason);
                    return;
                }
                {
                    std::unique_lock<std::mutex> lock(impl_->mutex);
                    if (impl_->stop_requested) {
                        return;
                    }
                    if (impl_->graceful_drain) {
                        impl_->RequestStopLocked();
                        lock.unlock();
                        impl_->NotifyAllWorkers();
                        return;
                    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    HAMetricManager::instance().inc_batch_record_retries();
#endif
                    ++impl_->retry_count;
                    impl_->in_retry = true;
                    impl_->last_error = err;
                    impl_->accepting = false;
                    impl_->retry_delay_ms = retry_delay.count();
                    impl_->PublishRuntime();
                    if (!retry_deadline.has_value() &&
                        impl_->config.retry_timeout.count() > 0) {
                        retry_deadline = std::chrono::steady_clock::now() +
                                         impl_->config.retry_timeout;
                    }
                    if (impl_->stop_requested || impl_->graceful_drain ||
                        impl_->writer_cv.wait_for(lock, retry_delay, [this] {
                            return impl_->stop_requested ||
                                   impl_->graceful_drain;
                        })) {
                        if (!impl_->stop_requested) {
                            impl_->RequestStopLocked();
                            lock.unlock();
                            impl_->NotifyAllWorkers();
                        }
                        return;
                    }
                }
                retry_delay = std::min(retry_delay * 2, kMaxRetryDelay);
                retry_attempt = true;
            }
        }
    });
    rollback.committed = true;
}

void OrderedOpLogWriter::RequestStop() {
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->RequestStopLocked();
    }
    impl_->NotifyAllWorkers();
}

void OrderedOpLogWriter::RequestGracefulDrain() {
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->graceful_drain = true;
        if (impl_->in_retry) {
            impl_->RequestStopLocked();
        } else {
            impl_->SealCommittedEntriesIfIdle();
        }
    }
    impl_->NotifyAllWorkers();
}

void OrderedOpLogWriter::Stop() {
    bool running;
    std::unique_ptr<DurableWaitTimerPool> pool_to_stop;
    const bool worker = current_writer_worker == impl_.get();
    Impl::TakenWaiters waiters;
    ErrorCode waiter_error;
    {
        std::unique_lock<std::mutex> lock(impl_->mutex);
        impl_->RequestStopLocked();
        const auto caller = std::this_thread::get_id();
        // Worker callbacks can request shutdown, but cannot wait for a joiner
        // that may itself be joining this worker. The owner completes Stop.
        if (impl_->joining) {
            if (!worker && impl_->join_owner != caller) {
                impl_->writer_cv.wait(lock, [this] { return impl_->joined; });
            }
            return;
        }
        if (impl_->joined) return;
        running = impl_->running;
        waiters = impl_->TakeAllWaiters();
        if (!worker) {
            impl_->joining = true;
            impl_->join_owner = caller;
            pool_to_stop = std::move(impl_->timer_pool);
        }
        waiter_error = impl_->terminal_state.has_value()
                           ? impl_->terminal_state->error
                           : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    impl_->NotifyAllWorkers();
    Impl::CompleteWaiters(std::move(waiters), waiter_error);
    if (worker) return;
    if (impl_->cancellation_thread.joinable()) {
        impl_->cancellation_thread.join();
    }
    if (pool_to_stop) {
        pool_to_stop->Stop();
        pool_to_stop.reset();
    }
    if (running) {
        for (auto& t : impl_->prepare_threads) {
            if (t.joinable()) {
                t.join();
            }
        }
        impl_->prepare_threads.clear();
    }
    if (running && impl_->writer_thread.joinable()) {
        impl_->writer_thread.join();
    }
    if (impl_->pipeline_hooks.cleanup_prepared) {
        std::vector<std::pair<std::shared_ptr<void>, bool>> to_clean;
        {
            std::lock_guard<std::mutex> lock(impl_->mutex);
            for (auto& s : impl_->inflight_slots) {
                if (s->staged) {
                    to_clean.emplace_back(std::move(s->staged),
                                          s->commit_attempted);
                }
            }
            impl_->inflight_slots.clear();
        }
        for (const auto& [staged, attempted] : to_clean) {
            impl_->pipeline_hooks.cleanup_prepared(staged, attempted);
        }
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->callback_stop_requested = true;
    }
    impl_->callback_cv.notify_all();
    if (running && impl_->callback_thread.joinable()) {
        impl_->callback_thread.join();
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->running = false;
    impl_->joined = true;
    impl_->writer_cv.notify_all();
}

}  // namespace mooncake
