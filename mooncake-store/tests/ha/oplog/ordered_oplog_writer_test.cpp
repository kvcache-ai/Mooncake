#include "ha/oplog/ordered_oplog_writer.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <async_simple/coro/FutureAwaiter.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/executors/SimpleExecutor.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha_metric_manager.h"

namespace mooncake::test {
namespace {

class TimeoutGate {
   public:
    explicit TimeoutGate(std::string failpoint = "durable_wait_before_timeout")
        : failpoint_(std::move(failpoint)) {
        char pattern[] = "/tmp/mooncake-durable-wait-XXXXXX";
        const char* directory = mkdtemp(pattern);
        if (!directory) throw std::runtime_error("cannot create timeout gate");
        root_ = directory;
        Save("MOONCAKE_TEST_FAILPOINT_DIR", previous_dir_);
        Save("MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC", previous_timeout_);
        try {
            std::ofstream arm(Path(".arm"));
            arm.put('\n');
            if (!arm) throw std::runtime_error("cannot arm timeout gate");
            // The outer CTest timeout handles failed tests; the gate must not
            // publish a result while registration is delayed within its budget.
            if (setenv("MOONCAKE_TEST_FAILPOINT_DIR", root_.c_str(), 1) != 0 ||
                setenv("MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC", "3600", 1) != 0)
                throw std::runtime_error("cannot enable timeout gate");
        } catch (...) {
            Close();
            throw;
        }
    }
    ~TimeoutGate() { Close(); }
    bool WaitForHit() const {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!std::filesystem::exists(Path(".hit")) &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return std::filesystem::exists(Path(".hit"));
    }
    bool Release() {
        if (released_) return true;
        if (!WaitForHit()) return false;
        std::ofstream release(Path(".release"));
        release.put('\n');
        if (!release) return false;
        released_ = true;
        return true;
    }
    void CancelOrRelease() {
        if (released_) return;
        if (!std::filesystem::remove(Path(".arm"))) {
            const auto claim = Path(".claimed." + std::to_string(getpid()));
            while (std::filesystem::exists(claim) &&
                   !std::filesystem::exists(Path(".hit")))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            if (std::filesystem::exists(Path(".hit"))) Release();
        }
        released_ = true;
    }
    void Close() {
        if (root_.empty()) return;
        CancelOrRelease();
        Restore("MOONCAKE_TEST_FAILPOINT_DIR", previous_dir_);
        Restore("MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC", previous_timeout_);
        std::filesystem::remove_all(root_);
        root_.clear();
    }

   private:
    std::string Path(const std::string& suffix) const {
        return root_ + "/" + failpoint_ + suffix;
    }
    static void Save(const char* name, std::optional<std::string>& value) {
        if (const char* current = std::getenv(name)) value = current;
    }
    static void Restore(const char* name,
                        const std::optional<std::string>& value) {
        if (value)
            setenv(name, value->c_str(), 1);
        else
            unsetenv(name);
    }
    std::string root_;
    std::string failpoint_;
    std::optional<std::string> previous_dir_, previous_timeout_;
    bool released_{false};
};

class FakeBatchWriter {
   public:
    using Clock = std::chrono::steady_clock;

    ErrorCode Write(const OpLogBatchRecord& batch,
                    const DurablePrefix& expected_prefix) {
        std::unique_lock<std::mutex> lock(mutex_);
        attempt_times_.push_back(Clock::now());
        attempt_cv_.notify_all();
        while (blocked_) {
            blocked_write_active_ = true;
            blocked_cv_.notify_all();
            blocked_cv_.wait(lock);
        }
        blocked_write_active_ = false;
        if (next_error_ != ErrorCode::OK) {
            ErrorCode err = next_error_;
            next_error_ = ErrorCode::OK;
            return err;
        }
        if (failures_remaining_ > 0) {
            --failures_remaining_;
            return repeated_error_;
        }
        writes_.push_back({.batch = batch, .expected_prefix = expected_prefix});
        if (writes_.size() == block_after_writes_) blocked_ = true;
        cv_.notify_all();
        return ErrorCode::OK;
    }

    std::vector<OpLogBatchRecord> Batches() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<OpLogBatchRecord> batches;
        batches.reserve(writes_.size());
        for (const auto& write : writes_) {
            batches.push_back(write.batch);
        }
        return batches;
    }

    std::vector<DurablePrefix> ExpectedPrefixes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<DurablePrefix> prefixes;
        prefixes.reserve(writes_.size());
        for (const auto& write : writes_) {
            prefixes.push_back(write.expected_prefix);
        }
        return prefixes;
    }

    bool WaitForWrites(size_t count, std::chrono::milliseconds timeout =
                                         std::chrono::milliseconds(1000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [&] { return writes_.size() >= count; });
    }

    bool WaitForAttempts(size_t count, std::chrono::milliseconds timeout =
                                           std::chrono::milliseconds(5000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return attempt_cv_.wait_for(
            lock, timeout, [&] { return attempt_times_.size() >= count; });
    }

    std::vector<Clock::time_point> AttemptTimes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return attempt_times_;
    }

    void FailNextWrite(ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        next_error_ = err;
    }
    void FailNextWrites(size_t count, ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        failures_remaining_ = count;
        repeated_error_ = err;
    }
    void AllowWrites() {
        std::lock_guard<std::mutex> lock(mutex_);
        next_error_ = ErrorCode::OK;
        failures_remaining_ = 0;
    }
    void BlockAfterWrites(size_t count) {
        std::lock_guard<std::mutex> lock(mutex_);
        block_after_writes_ = count;
    }
    void BlockWrites() {
        std::lock_guard<std::mutex> lock(mutex_);
        blocked_ = true;
    }
    void UnblockWrites() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            blocked_ = false;
        }
        blocked_cv_.notify_all();
    }
    void ClearWriteBlocks() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            block_after_writes_ = 0;
            blocked_ = false;
        }
        blocked_cv_.notify_all();
    }
    bool WaitForBlockedWrite(
        std::chrono::milliseconds timeout = std::chrono::milliseconds(1000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return blocked_cv_.wait_for(lock, timeout,
                                    [&] { return blocked_write_active_; });
    }

   private:
    struct WriteRecord {
        OpLogBatchRecord batch;
        DurablePrefix expected_prefix;
    };

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable attempt_cv_;
    std::condition_variable blocked_cv_;
    std::vector<WriteRecord> writes_;
    std::vector<Clock::time_point> attempt_times_;
    ErrorCode next_error_{ErrorCode::OK};
    ErrorCode repeated_error_{ErrorCode::OK};
    size_t failures_remaining_{0};
    size_t block_after_writes_{0};
    bool blocked_{false};
    bool blocked_write_active_{false};
};

class UnblockWritesOnExit {
   public:
    explicit UnblockWritesOnExit(FakeBatchWriter& storage)
        : storage_(storage) {}
    ~UnblockWritesOnExit() { storage_.ClearWriteBlocks(); }

   private:
    FakeBatchWriter& storage_;
};

class ReleaseCallbackOnExit {
   public:
    explicit ReleaseCallbackOnExit(std::promise<void>& release_callback)
        : release_callback_(release_callback) {}
    ReleaseCallbackOnExit(const ReleaseCallbackOnExit&) = delete;
    ReleaseCallbackOnExit& operator=(const ReleaseCallbackOnExit&) = delete;
    ~ReleaseCallbackOnExit() { Release(); }

    void Release() {
        if (!released_) {
            release_callback_.set_value();
            released_ = true;
        }
    }

   private:
    std::promise<void>& release_callback_;
    bool released_{false};
};

OpLogEntry MakeEntry(std::string key = "key", std::string payload = "value") {
    OpLogEntry entry;
    entry.timestamp_ms = 1234567890;
    entry.op_type = OpType::PUT_END;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
bool WaitForMetric(const std::function<bool()>& predicate) {
    for (int i = 0; i < 100; ++i) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
}
#endif

}  // namespace

namespace {

async_simple::coro::Lazy<ErrorCode> AwaitOnExecutor(
    OrderedOpLogWriter& writer, uint64_t sequence,
    std::promise<std::thread::id>& registered,
    std::promise<std::thread::id>& resumed) {
    auto future = writer.AwaitDurable(sequence);
    registered.set_value(std::this_thread::get_id());
    auto error = co_await std::move(future);
    resumed.set_value(std::this_thread::get_id());
    co_return error;
}

class OrderedOpLogWriterAwaitTest : public ::testing::Test {
   protected:
    void PauseTimeouts() { timeout_gate_ = std::make_unique<TimeoutGate>(); }
    bool ResumeTimeouts() { return timeout_gate_->Release(); }
    void CreateWriter(OrderedOpLogWriterConfig config = {},
                      OrderedOpLogWriter::TerminalCallback callback = {}) {
        writer_ = std::make_unique<OrderedOpLogWriter>(
            config,
            [this](const OpLogBatchRecord& batch, const DurablePrefix& prefix) {
                return storage_.Write(batch, prefix);
            },
            std::move(callback));
    }

    async_simple::Future<ErrorCode>& Await(uint64_t sequence) {
        waiters_.push_back(writer_->AwaitDurable(sequence));
        return waiters_.back();
    }

    void ExpectPending(async_simple::Future<ErrorCode>& waiter) {
        // Storage is gated, so readiness can be checked without a timeout.
        EXPECT_FALSE(waiter.hasResult());
    }

    void ExpectResult(async_simple::Future<ErrorCode>& waiter,
                      ErrorCode expected) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!waiter.hasResult() &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(waiter.hasResult());
        EXPECT_EQ(std::move(waiter).get(), expected);
    }

    void ExpectReadyResult(async_simple::Future<ErrorCode>& waiter,
                           ErrorCode expected) {
        ASSERT_TRUE(waiter.hasResult());
        EXPECT_EQ(std::move(waiter).get(), expected);
    }

    void ReenterFromContinuation(async_simple::Future<ErrorCode>& waiter) {
        waiter = std::move(waiter).thenValue([this](ErrorCode error) {
            // These methods all acquire the writer mutex. Inline completion
            // must not hold it, including terminal failure and Stop().
            writer_->IsAccepting();
            writer_->LastError();
            writer_->GetTerminalState();
            EXPECT_TRUE(writer_->AwaitDurable(0).hasResult());
            return error;
        });
    }

    void BlockCallback() {
        std::unique_lock<std::mutex> lock(callback_mutex_);
        callback_entered_ = true;
        callback_cv_.notify_all();
        callback_cv_.wait(lock, [this] { return callback_released_; });
    }

    bool WaitForCallback() {
        std::unique_lock<std::mutex> lock(callback_mutex_);
        return callback_cv_.wait_for(lock, std::chrono::seconds(5),
                                     [this] { return callback_entered_; });
    }

    void ReleaseCallback() {
        {
            std::lock_guard<std::mutex> lock(callback_mutex_);
            callback_released_ = true;
        }
        callback_cv_.notify_all();
    }

    void BlockCallbackAndNextWrite(uint64_t& sequence) {
        CreateWriter();
        auto first = writer_->Reserve();
        ASSERT_TRUE(first);
        ASSERT_TRUE(
            writer_->Commit(std::move(*first), MakeEntry("first"),
                            [this](const OpLogEntry&) { BlockCallback(); }));
        writer_->Start();
        ASSERT_TRUE(WaitForCallback());

        storage_.BlockWrites();
        auto second = writer_->Reserve();
        ASSERT_TRUE(second);
        auto pending =
            writer_->Commit(std::move(*second), MakeEntry("second"), {});
        ASSERT_TRUE(pending);
        ASSERT_TRUE(storage_.WaitForBlockedWrite());
        sequence = pending->sequence_id();
    }

    void CheckTerminal(ErrorCode error, OrderedOpLogWriterTerminalReason reason,
                       std::chrono::milliseconds retry_timeout = {}) {
        storage_.BlockWrites();
        storage_.FailNextWrites(100000, error);
        CreateWriter({.initial_durable_prefix = {.batch_id = 1, .last_seq = 10},
                      .retry_timeout = retry_timeout},
                     [this](const OrderedOpLogWriterTerminalState&) {
                         ++terminal_callbacks_;
                         BlockCallback();
                     });
        auto reservation = writer_->Reserve();
        ASSERT_TRUE(reservation.has_value());
        auto pending =
            writer_->Commit(std::move(*reservation), MakeEntry(), {});
        ASSERT_TRUE(pending.has_value());
        auto& first = Await(pending->sequence_id());
        auto& later = Await(pending->sequence_id() + 1);
        ReenterFromContinuation(first);
        writer_->Start();
        ASSERT_TRUE(storage_.WaitForBlockedWrite());
        ExpectPending(first);
        ExpectPending(later);
        storage_.UnblockWrites();
        ASSERT_TRUE(WaitForCallback());

        // Awaiters must wake before the terminal callback is allowed to finish.
        ExpectResult(first, error);
        ExpectResult(later, error);
        auto state = writer_->GetTerminalState();
        ASSERT_TRUE(state.has_value());
        EXPECT_EQ(state->reason, reason);
        EXPECT_EQ(state->error, error);
        EXPECT_EQ(state->durable_prefix.last_seq, 10);
        EXPECT_EQ(terminal_callbacks_.load(), 1);
        ExpectReadyResult(Await(pending->sequence_id()), error);
        ExpectReadyResult(Await(10), ErrorCode::OK);
        ReleaseCallback();
        writer_->Stop();
        ExpectReadyResult(Await(pending->sequence_id()), error);
    }

    void TearDown() override {
        if (timeout_gate_) timeout_gate_->CancelOrRelease();
        storage_.UnblockWrites();
        ReleaseCallback();
        if (writer_) writer_->Stop();
        writer_.reset();
        caller_executor_.reset();
        timeout_gate_.reset();
    }

    FakeBatchWriter storage_;
    std::optional<async_simple::executors::SimpleExecutor> caller_executor_;
    std::unique_ptr<OrderedOpLogWriter> writer_;
    std::deque<async_simple::Future<ErrorCode>> waiters_;
    std::atomic<int> terminal_callbacks_{0};
    std::atomic<bool> callback_finished_{false};
    std::mutex callback_mutex_;
    std::condition_variable callback_cv_;
    bool callback_entered_{false};
    bool callback_released_{false};
    std::unique_ptr<TimeoutGate> timeout_gate_;
};

}  // namespace

TEST_F(OrderedOpLogWriterAwaitTest,
       RestoredPrefixSucceedsBeforeStartAndAfterStop) {
    CreateWriter({.initial_durable_prefix = {.batch_id = 2, .last_seq = 10}});
    ExpectReadyResult(Await(0), ErrorCode::OK);
    ExpectReadyResult(Await(1), ErrorCode::OK);
    ExpectReadyResult(Await(10), ErrorCode::OK);
    writer_->Stop();
    ExpectReadyResult(Await(10), ErrorCode::OK);
    ExpectReadyResult(Await(11), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, TimedWaitDoesNotCancelOtherWaitersOrWrite) {
    storage_.BlockWrites();
    CreateWriter();
    writer_->Start();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    auto timed = writer_->AwaitDurable(pending->sequence_id(),
                                       std::chrono::milliseconds(10));
    auto untimed = writer_->AwaitDurable(pending->sequence_id());
    ReenterFromContinuation(timed);
    ExpectResult(timed, ErrorCode::PERSISTENT_FAIL);
    EXPECT_FALSE(untimed.hasResult());
    EXPECT_TRUE(writer_->IsAccepting());
    storage_.UnblockWrites();
    ExpectResult(untimed, ErrorCode::OK);
    auto retry = writer_->AwaitDurable(pending->sequence_id(),
                                       std::chrono::milliseconds::zero());
    ExpectReadyResult(retry, ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, StopDrainsTimedWaitersExactlyOnce) {
    CreateWriter();
    auto timed = writer_->AwaitDurable(1, std::chrono::hours(1));
    std::atomic<int> completions{0};
    auto completed = std::move(timed).thenValue([&](ErrorCode error) {
        ++completions;
        return error;
    });
    writer_->Stop();
    ExpectResult(completed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(completions.load(), 1);
}

TEST_F(OrderedOpLogWriterAwaitTest, CommittedSequenceWaitsForStorageSuccess) {
    storage_.BlockWrites();
    CreateWriter();
    writer_->Start();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    auto& waiter = Await(pending->sequence_id());
    ExpectPending(waiter);
    storage_.UnblockWrites();
    ExpectResult(waiter, ErrorCode::OK);
    // Registration after advancement cannot miss an earlier notification.
    ExpectReadyResult(Await(pending->sequence_id()), ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, PrefixAdvancesInStages) {
    storage_.BlockWrites();
    storage_.BlockAfterWrites(1);
    CreateWriter({.max_entries_per_batch = 3});
    for (int i = 0; i < 3; ++i) {
        auto reservation = writer_->Reserve();
        ASSERT_TRUE(reservation.has_value());
        ASSERT_TRUE(writer_->Commit(std::move(*reservation), MakeEntry(), {})
                        .has_value());
    }
    auto& third = Await(3);
    auto& second = Await(2);
    auto& first = Await(1);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    ExpectPending(first);
    storage_.UnblockWrites();
    ExpectResult(first, ErrorCode::OK);
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    ExpectPending(second);
    ExpectPending(third);
    storage_.UnblockWrites();
    ExpectResult(second, ErrorCode::OK);
    ExpectResult(third, ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest,
       NonRetryableFailureWakesBeforeTerminalCallback) {
    CheckTerminal(ErrorCode::INVALID_PARAMS,
                  OrderedOpLogWriterTerminalReason::kNonRetryableWriteError);
}

TEST_F(OrderedOpLogWriterAwaitTest, FencingFailurePreservesTerminalError) {
    CheckTerminal(ErrorCode::ETCD_TRANSACTION_FAIL,
                  OrderedOpLogWriterTerminalReason::kFenced);
}

TEST_F(OrderedOpLogWriterAwaitTest, RetryTimeoutWakesAllOutstandingWaiters) {
    CheckTerminal(ErrorCode::PERSISTENT_FAIL,
                  OrderedOpLogWriterTerminalReason::kRetryTimeout,
                  std::chrono::milliseconds(5));
}

TEST_F(OrderedOpLogWriterAwaitTest, StopWakesUncoveredWaitersBeforeStart) {
    CreateWriter();
    auto& waiter = Await(1);
    ReenterFromContinuation(waiter);
    ExpectPending(waiter);
    writer_->Stop();
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, StopWakesUncoveredWaitersAfterStart) {
    CreateWriter();
    writer_->Start();
    auto& waiter = Await(1);
    ReenterFromContinuation(waiter);
    ExpectPending(waiter);
    writer_->Stop();
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, RequestStopDoesNotRunWaitersInline) {
    using namespace std::chrono_literals;
    CreateWriter();
    writer_->Start();
    auto waiter = writer_->AwaitDurable(1).thenValue([this](ErrorCode error) {
        BlockCallback();
        return error;
    });
    auto signal =
        std::async(std::launch::async, [this] { writer_->RequestStop(); });
    // The leadership thread must be free to close ingress even when a
    // continuation cannot finish until that thread has made progress.
    EXPECT_TRUE(WaitForCallback());
    EXPECT_EQ(std::future_status::ready, signal.wait_for(1s));
    ReleaseCallback();
    signal.get();
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest,
       RequestStopCancelsWaitsWhileCallbackAndWriteAreBlocked) {
    using namespace std::chrono_literals;
    uint64_t sequence = 0;
    ASSERT_NO_FATAL_FAILURE(BlockCallbackAndNextWrite(sequence));
    auto timed = writer_->AwaitDurable(sequence, 1s);
    auto untimed =
        writer_->AwaitDurable(sequence).thenValue([this](ErrorCode error) {
            // Cancellation runs on a writer-owned thread. Re-entering Stop must
            // leave joins to the owner, even when a callback is still running.
            writer_->Stop();
            return error;
        });

    // Neither the backend nor the earlier callback can make progress until
    // the pending requests drain. TearDown releases both gates on failure.
    writer_->RequestStop();
    ExpectResult(timed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ExpectResult(untimed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, RequestStopFencesWaiterAgainstLateWrite) {
    using namespace std::chrono_literals;
    uint64_t sequence = 0;
    ASSERT_NO_FATAL_FAILURE(BlockCallbackAndNextWrite(sequence));
    auto& waiter = Await(sequence);

    // Keep the first callback busy until the in-flight write succeeds.
    // Only a new wait may observe that success after the stop signal.
    writer_->RequestStop();
    storage_.UnblockWrites();
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (writer_->AwaitDurable(sequence, 0ms).get() != ErrorCode::OK &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(ErrorCode::OK, writer_->AwaitDurable(sequence, 0ms).get());
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ReleaseCallback();
}

TEST_F(OrderedOpLogWriterAwaitTest, DurableCallbackCompletionIsNotRequired) {
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(),
                                   [this](const OpLogEntry&) {
                                       BlockCallback();
                                       callback_finished_ = true;
                                   });
    ASSERT_TRUE(pending.has_value());
    auto& waiter = Await(pending->sequence_id());
    writer_->Start();
    ASSERT_TRUE(WaitForCallback());
    ExpectResult(waiter, ErrorCode::OK);
    EXPECT_FALSE(callback_finished_.load());
    ReleaseCallback();
    writer_->Stop();
    EXPECT_TRUE(callback_finished_.load());
    ExpectResult(Await(pending->sequence_id()), ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, AllWaitersForSameSequenceWake) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    for (int i = 0; i < 8; ++i) Await(pending->sequence_id());
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    for (auto& waiter : waiters_) ExpectPending(waiter);
    storage_.UnblockWrites();
    for (auto& waiter : waiters_) ExpectResult(waiter, ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, DurableContinuationCanReenterWriter) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(
        writer_->Commit(std::move(*reservation), MakeEntry(), {}).has_value());
    auto& waiter = Await(1);
    ReenterFromContinuation(waiter);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    ExpectPending(waiter);
    storage_.UnblockWrites();
    ExpectResult(waiter, ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, CompletesWaitersInSequenceOrder) {
    storage_.BlockWrites();
    CreateWriter({.max_entries_per_batch = 3});
    for (int i = 0; i < 3; ++i) {
        auto reservation = writer_->Reserve();
        ASSERT_TRUE(reservation.has_value());
        ASSERT_TRUE(writer_->Commit(std::move(*reservation), MakeEntry(), {})
                        .has_value());
    }
    std::mutex mutex;
    std::vector<uint64_t> completed;
    for (uint64_t sequence : {3, 1, 2}) {
        auto& waiter = Await(sequence);
        waiter = std::move(waiter).thenValue([&, sequence](ErrorCode error) {
            std::lock_guard<std::mutex> lock(mutex);
            completed.push_back(sequence);
            return error;
        });
    }
    writer_->Start();
    EXPECT_TRUE(storage_.WaitForBlockedWrite());
    storage_.UnblockWrites();
    for (auto& waiter : waiters_) ExpectResult(waiter, ErrorCode::OK);
    writer_->Stop();
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(completed, (std::vector<uint64_t>{1, 2, 3}));
}

TEST_F(OrderedOpLogWriterAwaitTest,
       CompletesMixedTimedAndUntimedWaitersInSequenceOrder) {
    storage_.BlockWrites();
    CreateWriter({.max_entries_per_batch = 4});
    for (int i = 0; i < 4; ++i) {
        auto reservation = writer_->Reserve();
        ASSERT_TRUE(reservation.has_value());
        ASSERT_TRUE(writer_->Commit(std::move(*reservation), MakeEntry(), {})
                        .has_value());
    }
    std::mutex mutex;
    std::vector<std::pair<uint64_t, bool>> completed;
    auto register_waiter = [&](uint64_t sequence, bool timed) {
        auto future =
            timed ? writer_->AwaitDurable(sequence, std::chrono::hours(1))
                  : writer_->AwaitDurable(sequence);
        waiters_.push_back(
            std::move(future).thenValue([&, sequence, timed](ErrorCode error) {
                std::lock_guard<std::mutex> lock(mutex);
                completed.emplace_back(sequence, timed);
                return error;
            }));
    };
    register_waiter(4, true);
    register_waiter(2, true);
    register_waiter(3, false);
    register_waiter(1, true);
    register_waiter(2, false);

    writer_->Start();
    EXPECT_TRUE(storage_.WaitForBlockedWrite());
    storage_.UnblockWrites();
    for (auto& waiter : waiters_) ExpectResult(waiter, ErrorCode::OK);
    writer_->Stop();
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(completed,
              (std::vector<std::pair<uint64_t, bool>>{
                  {1, true}, {2, false}, {2, true}, {3, false}, {4, true}}));
}

TEST_F(OrderedOpLogWriterAwaitTest,
       OutstandingWaitAllowsOtherWorkOnSameExecutorThread) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(
        writer_->Commit(std::move(*reservation), MakeEntry(), {}).has_value());
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());

    std::promise<std::thread::id> registered;
    std::promise<std::thread::id> resumed;
    std::promise<std::thread::id> other_work;
    std::promise<ErrorCode> completed;
    auto registered_future = registered.get_future();
    auto resumed_future = resumed.get_future();
    auto work_future = other_work.get_future();
    auto completed_future = completed.get_future();
    async_simple::executors::SimpleExecutor executor(1);
    AwaitOnExecutor(*writer_, 1, registered, resumed)
        .via(&executor)
        .start([&](async_simple::Try<ErrorCode>&& result) {
            if (result.hasError()) {
                completed.set_exception(result.getException());
            } else {
                completed.set_value(result.value());
            }
        });
    const auto registered_status =
        registered_future.wait_for(std::chrono::seconds(5));
    EXPECT_EQ(registered_status, std::future_status::ready);
    EXPECT_TRUE(executor.schedule(
        [&] { other_work.set_value(std::this_thread::get_id()); }));
    const auto work_status = work_future.wait_for(std::chrono::seconds(5));
    EXPECT_EQ(work_status, std::future_status::ready);
    EXPECT_EQ(completed_future.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);

    // Always release storage and drain the writer before destroying executor,
    // even if a non-blocking/scheduling assertion above failed.
    storage_.UnblockWrites();
    const auto completed_status =
        completed_future.wait_for(std::chrono::seconds(5));
    writer_->Stop();
    EXPECT_EQ(completed_status, std::future_status::ready);
    if (completed_status == std::future_status::ready) {
        EXPECT_EQ(completed_future.get(), ErrorCode::OK);
    }
    if (registered_status == std::future_status::ready &&
        work_status == std::future_status::ready) {
        const auto executor_thread = registered_future.get();
        EXPECT_EQ(work_future.get(), executor_thread);
        if (resumed_future.wait_for(std::chrono::milliseconds(0)) ==
            std::future_status::ready) {
            EXPECT_EQ(resumed_future.get(), executor_thread);
        } else {
            ADD_FAILURE() << "durability coroutine did not resume";
        }
    }
}

TEST(OrderedOpLogWriterMetricsTest, RuntimeSnapshotTracksAdmission) {
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [](const OpLogBatchRecord&, const DurablePrefix&) {
            return ErrorCode::OK;
        });
    writer.ActivateRuntimeMetrics();
    auto snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_TRUE(snapshot.accepting);
    EXPECT_EQ(snapshot.waiting_slots, 0);

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_EQ(snapshot.waiting_slots, 1);
    writer.Abort(std::move(*reservation));
    snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_EQ(snapshot.waiting_slots, 0);
}

TEST(OrderedOpLogWriterMetricsTest,
     CandidateAndOldDestructorCannotOverwriteOwner) {
    auto write = [](const OpLogBatchRecord&, const DurablePrefix&) {
        return ErrorCode::OK;
    };
    auto old = std::make_unique<OrderedOpLogWriter>(
        OrderedOpLogWriterConfig{
            .initial_durable_prefix = {.batch_id = 1, .last_seq = 10}},
        write);
    old->ActivateRuntimeMetrics();
    auto& metrics = HAMetricManager::instance();
    {
        OrderedOpLogWriter rejected({}, write);
        EXPECT_EQ(metrics.get_writer_runtime().durable_sequence, 10);
    }
    EXPECT_TRUE(metrics.get_writer_runtime().accepting);
    OrderedOpLogWriter replacement(
        OrderedOpLogWriterConfig{
            .initial_durable_prefix = {.batch_id = 2, .last_seq = 20}},
        write);
    EXPECT_EQ(metrics.get_writer_runtime().durable_sequence, 10);
    replacement.ActivateRuntimeMetrics();
    old->Stop();
    old.reset();
    EXPECT_TRUE(metrics.get_writer_runtime().accepting);
    EXPECT_EQ(metrics.get_writer_runtime().durable_sequence, 20);
    replacement.Stop();
    EXPECT_FALSE(metrics.get_writer_runtime().accepting);
}

TEST(OrderedOpLogWriterAdmissionTest, AbortLeavesNoSequenceGap) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    writer.Abort(std::move(*first));

    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    auto pending = writer.Commit(std::move(*second), MakeEntry(),
                                 [](const OpLogEntry&) {});
    ASSERT_TRUE(pending.has_value());

    EXPECT_EQ(1u, pending->sequence_id());
}

TEST(OrderedOpLogWriterAdmissionTest, CommitAssignsContiguousSequences) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 3},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    auto third = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(third.has_value());

    auto p1 =
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {});
    auto p2 =
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {});
    auto p3 =
        writer.Commit(std::move(*third), MakeEntry("k3"), [](const auto&) {});

    ASSERT_TRUE(p1.has_value());
    ASSERT_TRUE(p2.has_value());
    ASSERT_TRUE(p3.has_value());
    EXPECT_EQ(1u, p1->sequence_id());
    EXPECT_EQ(2u, p2->sequence_id());
    EXPECT_EQ(3u, p3->sequence_id());
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
TEST(OrderedOpLogWriterMetricTest, RecordsDurabilityQueuesAndRetry) {
    FakeBatchWriter storage;
    storage.FailNextWrites(1, ErrorCode::PERSISTENT_FAIL);
    auto& metrics = HAMetricManager::instance();
    const auto batches_before =
        metrics.get_batch_record_durable_batches_total();
    const auto entries_before =
        metrics.get_batch_record_durable_entries_total();
    const auto retries_before = metrics.get_batch_record_retries_total();

    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    std::atomic<bool> callback_done{false};
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry(),
                            [&](const OpLogEntry&) { callback_done = true; })
                    .has_value());

    ASSERT_TRUE(WaitForMetric([&] { return callback_done.load(); }));
    writer.Stop();

    EXPECT_EQ(batches_before + 1,
              metrics.get_batch_record_durable_batches_total());
    EXPECT_EQ(entries_before + 1,
              metrics.get_batch_record_durable_entries_total());
    EXPECT_EQ(retries_before + 1, metrics.get_batch_record_retries_total());
    EXPECT_EQ(1, metrics.get_batch_record_last_batch_id());
    EXPECT_EQ(1, metrics.get_batch_record_durable_sequence());
    EXPECT_EQ(0, metrics.get_batch_record_committed_queue_depth());
    EXPECT_EQ(0, metrics.get_batch_record_callback_queue_depth());
}
#endif

TEST(OrderedOpLogWriterAdmissionTest,
     InvalidEntryDoesNotConsumeSequenceOrInvokeCallback) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto invalid_reservation = writer.Reserve();
    ASSERT_TRUE(invalid_reservation.has_value());
    auto invalid = MakeEntry("bad");
    invalid.tenant_id = "_reserved";
    bool callback_called = false;
    auto rejected =
        writer.Commit(std::move(*invalid_reservation), std::move(invalid),
                      [&](const OpLogEntry&) { callback_called = true; });
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, rejected.error());
    EXPECT_FALSE(callback_called);

    auto valid_reservation = writer.Reserve();
    ASSERT_TRUE(valid_reservation.has_value());
    auto accepted = writer.Commit(std::move(*valid_reservation), MakeEntry(),
                                  [](const OpLogEntry&) {});
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(1u, accepted->sequence_id());
}

TEST(OrderedOpLogWriterAdmissionTest, RejectsOpTypeOutsideEnumRange) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto invalid = MakeEntry();
    invalid.op_type = static_cast<OpType>(255);
    auto rejected = writer.Commit(std::move(*reservation), std::move(invalid),
                                  [](const OpLogEntry&) {});

    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, rejected.error());
}

TEST(OrderedOpLogWriterAdmissionTest,
     ReserveFailsWhenOpenWaitingSlotsReachMax) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    EXPECT_TRUE(first.has_value());
    EXPECT_TRUE(second.has_value());
    auto third = writer.Reserve();

    ASSERT_FALSE(third.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, third.error());
}

TEST(OrderedOpLogWriterAdmissionTest,
     ReserveFailsWhenInitialDurablePrefixCannotAdvance) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{
            .max_entries_per_batch = 2,
            .initial_durable_prefix = {.batch_id = 1, .last_seq = UINT64_MAX}},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto reservation = writer.Reserve();

    ASSERT_FALSE(reservation.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, reservation.error());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, writer.LastError());
}

TEST(OrderedOpLogWriterAdmissionTest, MoveAssigningReservationReleasesOldSlot) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());

    *first = std::move(*second);
    EXPECT_TRUE(writer.Reserve().has_value());
}

TEST(OrderedOpLogWriterAdmissionTest, DestroyingReservationReleasesSlot) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    {
        auto reservation = writer.Reserve();
        ASSERT_TRUE(reservation.has_value());
    }

    EXPECT_TRUE(writer.Reserve().has_value());
}

TEST(OrderedOpLogWriterAdmissionTest,
     SealingCommittedEntriesFreesWaitingSlots) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForWrites(1));

    auto second = writer.Reserve();
    EXPECT_TRUE(second.has_value());
    writer.Stop();
}

TEST(OrderedOpLogWriterAdmissionTest,
     FirstCommitFreesOpenSlotBeforeWriterThreadRuns) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());

    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());

    writer.Start();
    ASSERT_TRUE(storage.WaitForWrites(2));
    writer.Stop();
}

TEST(OrderedOpLogWriterAdmissionTest, StopClosesAdmission) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    writer.Start();
    writer.Stop();

    EXPECT_FALSE(writer.IsAccepting());
    auto reservation = writer.Reserve();
    ASSERT_FALSE(reservation.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, reservation.error());
}

TEST(OrderedOpLogWriterAdmissionTest, StopRejectsOutstandingReservation) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    writer.Start();
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    writer.Stop();

    auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), [](const auto&) {});
    ASSERT_FALSE(pending.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, pending.error());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterAdmissionTest,
     OpenBatchCapacityRecoversAfterInflightWrite) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto second = writer.Reserve();
    auto third = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(third.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*third), MakeEntry("k3"), [](const auto&) {})
            .has_value());

    auto full = writer.Reserve();
    ASSERT_FALSE(full.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, full.error());

    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(2));
    EXPECT_TRUE(writer.Reserve().has_value());
    writer.Stop();
}

TEST(OrderedOpLogWriterAdmissionTest,
     ExistingReservationCanCommitAfterAcceptingFalse) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto existing = writer.Reserve();
    ASSERT_TRUE(existing.has_value());
    auto failing = writer.Reserve();
    ASSERT_TRUE(failing.has_value());
    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    ASSERT_TRUE(
        writer
            .Commit(std::move(*failing), MakeEntry("fail"), [](const auto&) {})
            .has_value());

    for (int i = 0; i < 100 && writer.IsAccepting(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_FALSE(writer.IsAccepting());

    auto pending = writer.Commit(std::move(*existing), MakeEntry("existing"),
                                 [](const auto&) {});
    EXPECT_TRUE(pending.has_value());
    writer.Stop();
}

TEST(OrderedOpLogWriterLoopTest,
     WritesSingleEntryWithoutWaitingForMaxBatchSize) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1024},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    ASSERT_TRUE(storage.WaitForWrites(1));
    auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterLoopTest, ContinuesFromInitialDurablePrefix) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{
            .max_entries_per_batch = 4,
            .initial_durable_prefix = {.batch_id = 7, .last_seq = 42}},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer.Commit(std::move(*reservation), MakeEntry("k1"),
                                 [](const auto&) {});
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(43u, pending->sequence_id());

    ASSERT_TRUE(storage.WaitForWrites(1));
    auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(8u, batches[0].batch_id);
    EXPECT_EQ(43u, batches[0].first_seq);
    EXPECT_EQ(43u, batches[0].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterLoopTest, CommitWhileReadyBatchExistsFormsNextBatch) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());
    writer.Start();

    ASSERT_TRUE(storage.WaitForWrites(2));
    auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    ASSERT_EQ(1u, batches[1].entries.size());
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(2u, batches[1].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterLoopTest, CommitsDuringInflightWriteFormNextBatch) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());

    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(2));
    auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ(1u, batches[1].entries.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(2u, batches[1].first_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterLoopTest,
     DoesNotWaitForUncommittedReservationsBeforeDraining) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto uncommitted = writer.Reserve();
    auto committed = writer.Reserve();
    ASSERT_TRUE(uncommitted.has_value());
    ASSERT_TRUE(committed.has_value());
    ASSERT_TRUE(
        writer
            .Commit(std::move(*committed), MakeEntry("k1"), [](const auto&) {})
            .has_value());

    ASSERT_TRUE(storage.WaitForWrites(1));
    auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].entries.size());
    writer.Abort(std::move(*uncommitted));
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, FirstStorageFailureStopsNewReservations) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    for (int i = 0; i < 100 && writer.IsAccepting(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    EXPECT_FALSE(writer.IsAccepting());
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, writer.LastError());
    EXPECT_FALSE(writer.Reserve().has_value());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, NonRetryableFailureLatchesTerminalState) {
    FakeBatchWriter storage;
    std::mutex mutex;
    std::condition_variable cv;
    int terminal_callbacks = 0;
    std::optional<OrderedOpLogWriterTerminalState> callback_state;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        },
        [&](const OrderedOpLogWriterTerminalState& state) {
            std::lock_guard<std::mutex> lock(mutex);
            ++terminal_callbacks;
            callback_state = state;
            cv.notify_all();
        });
    writer.Start();

    auto held = writer.Reserve();
    auto failing = writer.Reserve();
    ASSERT_TRUE(held.has_value());
    ASSERT_TRUE(failing.has_value());
    storage.FailNextWrite(ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(
        writer
            .Commit(std::move(*failing), MakeEntry("fail"), [](const auto&) {})
            .has_value());

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(1),
                                [&] { return terminal_callbacks == 1; }));
    }
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kNonRetryableWriteError,
              state->reason);
    EXPECT_EQ(0u, state->durable_prefix.batch_id);
    EXPECT_EQ(0u, state->durable_prefix.last_seq);
    EXPECT_NE(0u, state->occurred_at_ms);
    ASSERT_TRUE(callback_state.has_value());
    EXPECT_EQ(state->error, callback_state->error);
    EXPECT_FALSE(writer.IsAccepting());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, writer.LastError());
    auto reserve_after_terminal = writer.Reserve();
    ASSERT_FALSE(reserve_after_terminal.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, reserve_after_terminal.error());

    auto committed =
        writer.Commit(std::move(*held), MakeEntry(), [](const auto&) {});
    ASSERT_FALSE(committed.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, committed.error());
    auto reused =
        writer.Commit(std::move(*held), MakeEntry(), [](const auto&) {});
    ASSERT_FALSE(reused.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, reused.error());
    writer.Stop();
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, writer.LastError());
    const auto state_after_stop = writer.GetTerminalState();
    ASSERT_TRUE(state_after_stop.has_value());
    EXPECT_EQ(state->error, state_after_stop->error);
    EXPECT_EQ(state->reason, state_after_stop->reason);
    EXPECT_EQ(state->durable_prefix.batch_id,
              state_after_stop->durable_prefix.batch_id);
    EXPECT_EQ(state->durable_prefix.last_seq,
              state_after_stop->durable_prefix.last_seq);
    EXPECT_EQ(state->occurred_at_ms, state_after_stop->occurred_at_ms);
    EXPECT_EQ(1, terminal_callbacks);
}

TEST(OrderedOpLogWriterFailureTest, TransactionConflictBecomesFencedTerminal) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrite(ErrorCode::ETCD_TRANSACTION_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*reservation), MakeEntry(), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForAttempts(1));
    for (int i = 0; i < 100 && !writer.GetTerminalState().has_value(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kFenced, state->reason);
    EXPECT_EQ(1u, storage.AttemptTimes().size());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest,
     DoesNotInvokeCallbacksWhileBatchIsUndurable) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    std::atomic<int> callbacks{0};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [&](const auto&) { ++callbacks; })
                    .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    EXPECT_EQ(0, callbacks.load());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, RetryTimeoutStopsFurtherAttempts) {
    using namespace std::chrono_literals;

    FakeBatchWriter storage;
    std::atomic<int> terminal_callbacks{0};
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1,
                                 .retry_timeout = 50ms},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        },
        [&](const OrderedOpLogWriterTerminalState&) { ++terminal_callbacks; });
    writer.Start();

    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    for (int i = 0; i < 200 && !writer.GetTerminalState().has_value(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kRetryTimeout, state->reason);
    EXPECT_NE(0u, state->occurred_at_ms);
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, writer.LastError());
    EXPECT_EQ(0u,
              HAMetricManager::instance().get_writer_runtime().retry_delay_ms);
    for (int i = 0; i < 100 && terminal_callbacks.load() != 1; ++i) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_EQ(1, terminal_callbacks.load());

    const size_t attempts_after_terminal = storage.AttemptTimes().size();
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(attempts_after_terminal, storage.AttemptTimes().size());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest,
     SuccessBeforeRetryTimeoutDoesNotBecomeTerminal) {
    using namespace std::chrono_literals;

    FakeBatchWriter storage;
    std::atomic<int> terminal_callbacks{0};
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1,
                                 .retry_timeout = 2s},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        },
        [&](const OrderedOpLogWriterTerminalState&) { ++terminal_callbacks; });
    writer.Start();

    storage.FailNextWrites(1, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    ASSERT_TRUE(storage.WaitForWrites(1));
    for (int i = 0; i < 100 && !writer.IsAccepting(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    EXPECT_EQ(0, terminal_callbacks.load());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_EQ(ErrorCode::OK, writer.LastError());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, RetriesSameBatchUntilSuccess) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(2, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    ASSERT_TRUE(storage.WaitForWrites(1));
    auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, RetryBackoffGrowsAndCaps) {
    using namespace std::chrono_literals;

    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(12, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    ASSERT_TRUE(storage.WaitForAttempts(13));
    const auto attempts = storage.AttemptTimes();
    ASSERT_GE(attempts.size(), 13u);
    EXPECT_GE(attempts[9] - attempts[0], 400ms);
    EXPECT_GE(attempts[11] - attempts[10], 800ms);
    EXPECT_LT(attempts[12] - attempts[11], 1500ms);
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, RetryBackoffResetsAfterSuccess) {
    using namespace std::chrono_literals;

    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());

    storage.FailNextWrites(10, ErrorCode::PERSISTENT_FAIL);
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForWrites(1, 5s));
    const auto first_batch_attempts = storage.AttemptTimes();
    ASSERT_GE(first_batch_attempts.size(), 11u);
    EXPECT_GE(first_batch_attempts[9] - first_batch_attempts[0], 400ms);

    storage.FailNextWrites(1, ErrorCode::PERSISTENT_FAIL);
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForAttempts(13));

    const auto attempts = storage.AttemptTimes();
    ASSERT_GE(attempts.size(), 13u);
    EXPECT_LT(attempts[12] - attempts[11], 250ms);
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, StopInterruptsRetryBackoff) {
    using namespace std::chrono_literals;

    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());
    ASSERT_TRUE(storage.WaitForAttempts(11));
    const auto attempts = storage.AttemptTimes();
    ASSERT_GE(attempts.size(), 11u);
    EXPECT_GE(attempts[10] - attempts[0], 800ms);

    const auto started_at = FakeBatchWriter::Clock::now();
    writer.Stop();
    EXPECT_LT(FakeBatchWriter::Clock::now() - started_at, 250ms);
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    EXPECT_EQ(0u,
              HAMetricManager::instance().get_writer_runtime().retry_delay_ms);
}

TEST_F(OrderedOpLogWriterAwaitTest,
       RequestStopInterruptsRetryBackoffAndWakesWaitersBeforeStop) {
    using namespace std::chrono_literals;

    CreateWriter(OrderedOpLogWriterConfig{.max_entries_per_batch = 1});
    writer_->Start();
    storage_.FailNextWrites(100000, ErrorCode::ETCD_OPERATION_ERROR);
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry("k1"),
                                   [](const auto&) {});
    ASSERT_TRUE(pending.has_value());
    auto& waiter = Await(pending->sequence_id());
    auto timed = writer_->AwaitDurable(pending->sequence_id(), 1min);
    ASSERT_TRUE(storage_.WaitForAttempts(2));
    ExpectPending(waiter);
    ExpectPending(timed);

    writer_->RequestStop();
    EXPECT_FALSE(writer_->IsAccepting());
    auto rejected = writer_->Reserve();
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, rejected.error());
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ExpectResult(timed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_FALSE(writer_->GetTerminalState().has_value());
    EXPECT_EQ(0u,
              HAMetricManager::instance().get_writer_runtime().retry_delay_ms);

    writer_->RequestStop();
    writer_->Stop();
}

TEST(OrderedOpLogWriterFailureTest, SuccessAfterRetryRestoresAccepting) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.FailNextWrites(1, ErrorCode::PERSISTENT_FAIL);
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [](const auto&) {})
                    .has_value());

    ASSERT_TRUE(storage.WaitForWrites(1));
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_TRUE(writer.Reserve().has_value());
    writer.Stop();
}

TEST(OrderedOpLogWriterFailureTest, LaterBatchDoesNotOvertakeStuckBatch) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());

    storage.FailNextWrites(100000, ErrorCode::PERSISTENT_FAIL);
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), [](const auto&) {})
            .has_value());
    for (int i = 0; i < 100 && writer.IsAccepting(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_FALSE(writer.IsAccepting());

    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());
    storage.AllowWrites();

    ASSERT_TRUE(storage.WaitForWrites(2));
    auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(2u, batches[1].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterCallbackTest, DispatchesCallbacksInBatchSequenceOrder) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    std::mutex mutex;
    std::condition_variable cv;
    std::vector<uint64_t> callback_sequences;
    auto callback = [&](const OpLogEntry& entry) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            callback_sequences.push_back(entry.sequence_id);
        }
        cv.notify_all();
    };

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(writer.Commit(std::move(*first), MakeEntry("k1"), callback)
                    .has_value());
    ASSERT_TRUE(writer.Commit(std::move(*second), MakeEntry("k2"), callback)
                    .has_value());
    writer.Start();

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return callback_sequences.size() == 2;
        }));
        EXPECT_EQ((std::vector<uint64_t>{1, 2}), callback_sequences);
    }
    writer.Stop();
}

TEST(OrderedOpLogWriterCallbackTest,
     DispatchesCallbacksAcrossBatchesInGlobalOrder) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    std::mutex mutex;
    std::condition_variable cv;
    std::vector<uint64_t> callback_sequences;
    auto callback = [&](const OpLogEntry& entry) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            callback_sequences.push_back(entry.sequence_id);
        }
        cv.notify_all();
    };
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(writer.Commit(std::move(*first), MakeEntry("k1"), callback)
                    .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(writer.Commit(std::move(*second), MakeEntry("k2"), callback)
                    .has_value());
    storage.UnblockWrites();

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return callback_sequences.size() == 2;
        }));
        EXPECT_EQ((std::vector<uint64_t>{1, 2}), callback_sequences);
    }
    writer.Stop();
}

TEST(OrderedOpLogWriterCallbackTest,
     StopDrainsCallbacksFromInflightSuccessfulWrite) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    std::atomic<int> callbacks{0};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [&](const auto&) { ++callbacks; })
                    .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    std::thread stopper([&] { writer.Stop(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    storage.UnblockWrites();
    stopper.join();

    EXPECT_EQ(1, callbacks.load());
}

TEST(OrderedOpLogWriterCallbackTest, SlowCallbackDoesNotPreventNextBatchWrite) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    std::mutex mutex;
    std::condition_variable callback_started_cv;
    std::condition_variable release_callback_cv;
    bool callback_started = false;
    bool release_callback = false;
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*first), MakeEntry("k1"),
                            [&](const auto&) {
                                std::unique_lock<std::mutex> lock(mutex);
                                callback_started = true;
                                callback_started_cv.notify_all();
                                release_callback_cv.wait(
                                    lock, [&] { return release_callback; });
                            })
                    .has_value());
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(callback_started_cv.wait_for(
            lock, std::chrono::seconds(1), [&] { return callback_started; }));
    }

    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), [](const auto&) {})
            .has_value());

    EXPECT_TRUE(storage.WaitForWrites(2, std::chrono::milliseconds(100)));
    {
        std::lock_guard<std::mutex> lock(mutex);
        release_callback = true;
    }
    release_callback_cv.notify_all();
    writer.Stop();
}

TEST(OrderedOpLogWriterCallbackTest, QueuesOnlyRealCallbacksInSequenceOrder) {
    FakeBatchWriter storage;
    std::vector<uint64_t> callback_sequences;
    std::promise<void> callback_started;
    auto started = callback_started.get_future();
    OrderedOpLogWriter writer({}, [&](const auto& batch, const auto& prefix) {
        return storage.Write(batch, prefix);
    });
    writer.ActivateRuntimeMetrics();
    writer.Start();

    std::promise<void> release_callback;
    auto release = release_callback.get_future().share();
    ReleaseCallbackOnExit release_on_exit(release_callback);
    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(writer.Commit(std::move(*first), MakeEntry("first"),
                              [&, release](const OpLogEntry& entry) {
                                  callback_started.set_value();
                                  release.wait();
                                  callback_sequences.push_back(
                                      entry.sequence_id);
                              }));
    ASSERT_EQ(std::future_status::ready,
              started.wait_for(std::chrono::seconds(5)));

    auto empty_callbacks = writer.ReserveBatch(2);
    ASSERT_TRUE(empty_callbacks.has_value());
    ASSERT_TRUE(writer.CommitBatch(std::move(*empty_callbacks),
                                   {MakeEntry("null1"), MakeEntry("null2")},
                                   nullptr));
    auto real_callbacks = writer.ReserveBatch(2);
    ASSERT_TRUE(real_callbacks.has_value());
    auto last = writer.CommitBatch(
        std::move(*real_callbacks), {MakeEntry("real1"), MakeEntry("real2")},
        [&](const OpLogEntry& entry) {
            callback_sequences.push_back(entry.sequence_id);
        });
    ASSERT_TRUE(last.has_value());
    EXPECT_EQ(
        ErrorCode::OK,
        writer.AwaitDurable(last->back().sequence_id(), std::chrono::seconds(5))
            .get());
    EXPECT_EQ(
        2u,
        HAMetricManager::instance().get_writer_runtime().callback_queue_depth);

    release_on_exit.Release();
    writer.Stop();
    EXPECT_EQ((std::vector<uint64_t>{1, 4, 5}), callback_sequences);
    EXPECT_EQ(
        0u,
        HAMetricManager::instance().get_writer_runtime().callback_queue_depth);
}

TEST(OrderedOpLogWriterAdmissionTest, CommitBatchSealsWholeGroupIntoOneRecord) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.ReserveBatch(2);
    ASSERT_TRUE(reservation.has_value());
    std::atomic<size_t> callbacks{0};
    std::vector<OpLogEntry> entries;
    entries.push_back(MakeEntry("g1"));
    entries.push_back(MakeEntry("g2"));
    auto pending =
        writer.CommitBatch(std::move(*reservation), std::move(entries),
                           [&](const OpLogEntry&) { ++callbacks; });
    ASSERT_TRUE(pending.has_value());
    ASSERT_EQ(2u, pending->size());
    EXPECT_EQ(1u, (*pending)[0].sequence_id());
    EXPECT_EQ(2u, (*pending)[1].sequence_id());

    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();

    auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(2u, batches[0].entries.size());
    EXPECT_EQ("g1", batches[0].entries[0].object_key);
    EXPECT_EQ("g2", batches[0].entries[1].object_key);
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(2u, batches[0].last_seq);
    EXPECT_EQ(2u, callbacks.load());
}

TEST(OrderedOpLogWriterAdmissionTest, CommitBatchKeepsNeighborEntriesOutside) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 3},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    // The plain commit seals first and keeps the writer busy, so the group
    // queues behind it and must come out as its own record.
    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("plain"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForWrites(1));

    auto reservation = writer.ReserveBatch(2);
    ASSERT_TRUE(reservation.has_value());
    std::vector<OpLogEntry> entries;
    entries.push_back(MakeEntry("g1"));
    entries.push_back(MakeEntry("g2"));
    ASSERT_TRUE(writer
                    .CommitBatch(std::move(*reservation), std::move(entries),
                                 [](const auto&) {})
                    .has_value());
    ASSERT_TRUE(storage.WaitForWrites(2));
    writer.Stop();

    auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("plain", batches[0].entries[0].object_key);
    ASSERT_EQ(2u, batches[1].entries.size());
    EXPECT_EQ("g1", batches[1].entries[0].object_key);
    EXPECT_EQ("g2", batches[1].entries[1].object_key);
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(3u, batches[1].last_seq);
}

TEST(OrderedOpLogWriterAdmissionTest, ReserveBatchEnforcesAdmissionCap) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    // A group larger than the batch cap is rejected up front rather than
    // producing an oversized record the backend might refuse.
    auto oversized = writer.ReserveBatch(3);
    ASSERT_FALSE(oversized.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, oversized.error());

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    auto no_room = writer.ReserveBatch(2);
    ASSERT_FALSE(no_room.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, no_room.error());

    writer.Abort(std::move(*first));
    auto reservation = writer.ReserveBatch(2);
    ASSERT_TRUE(reservation.has_value());
    writer.Abort(std::move(*reservation));

    auto zero = writer.ReserveBatch(0);
    ASSERT_FALSE(zero.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, zero.error());
}

TEST(OrderedOpLogWriterAdmissionTest,
     ReserveBatchAllowsOversizeIndivisibleGroup) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.ReserveBatch(6, /*allow_oversize=*/true);
    ASSERT_TRUE(reservation.has_value());
    std::vector<OpLogEntry> entries;
    for (int i = 0; i < 6; ++i) {
        entries.push_back(MakeEntry("key" + std::to_string(i)));
    }
    ASSERT_TRUE(writer
                    .CommitBatch(std::move(*reservation), std::move(entries),
                                 [](const auto&) {})
                    .has_value());
    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();

    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(6u, batches[0].entries.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(6u, batches[0].last_seq);
}

TEST(OrderedOpLogWriterAdmissionTest,
     OversizeAdmissionKeepsNormalBackpressure) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 3},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    auto no_room = writer.ReserveBatch(3);
    ASSERT_FALSE(no_room.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, no_room.error());

    auto within_count_cap = writer.ReserveBatch(3, /*allow_oversize=*/true);
    ASSERT_TRUE(within_count_cap.has_value());
    auto stacked = writer.ReserveBatch(4, /*allow_oversize=*/true);
    ASSERT_FALSE(stacked.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, stacked.error());
    auto normal = writer.Reserve();
    ASSERT_FALSE(normal.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, normal.error());
    writer.Abort(std::move(*within_count_cap));

    auto oversize = writer.ReserveBatch(4, /*allow_oversize=*/true);
    ASSERT_TRUE(oversize.has_value());
    writer.Abort(std::move(*first));
    writer.Abort(std::move(*oversize));

    auto zero = writer.ReserveBatch(0, /*allow_oversize=*/true);
    ASSERT_FALSE(zero.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, zero.error());
    writer.Stop();
}

TEST(OrderedOpLogWriterAdmissionTest,
     OversizeGroupOverRecordLimitIsRejectedWithoutTerminal) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2,
                                 .max_batch_record_bytes = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.ReserveBatch(3, /*allow_oversize=*/true);
    ASSERT_TRUE(reservation.has_value());
    std::vector<OpLogEntry> entries;
    for (int i = 0; i < 3; ++i) {
        entries.push_back(MakeEntry("over" + std::to_string(i)));
    }
    auto committed = writer.CommitBatch(std::move(*reservation),
                                        std::move(entries), [](const auto&) {});
    ASSERT_FALSE(committed.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, committed.error());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    auto retry = writer.ReserveBatch(3, /*allow_oversize=*/true);
    ASSERT_TRUE(retry.has_value());
    writer.Abort(std::move(*retry));

    // The rejected reservation released its slots and consumed no sequence
    // id; the next commit starts at sequence 1.
    auto next = writer.Reserve();
    ASSERT_TRUE(next.has_value());
    auto next_handle =
        writer.Commit(std::move(*next), MakeEntry("after"), [](const auto&) {});
    ASSERT_TRUE(next_handle.has_value());
    EXPECT_EQ(1u, next_handle->sequence_id());
    ASSERT_TRUE(storage.WaitForWrites(1));
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    writer.Stop();
}

TEST(OrderedOpLogWriterAdmissionTest, RepairGroupEnforcesExactRecordBudget) {
    const std::vector<OpLogEntry> entries{
        MakeEntry("a\"\\3", std::string("\0\xff"
                                        "ab",
                                        4)),
        MakeEntry("b", "x")};
    // Use the real encoder, adding independent decimal-width headroom for the
    // three record IDs and the checksum. A one-byte difference need not
    // correspond to a one-byte change in the input payload after base64.
    const OpLogBatchRecord sample{
        .batch_id = 1, .first_seq = 1, .last_seq = 2, .entries = entries};
    const auto encoded = EncodeOpLogBatchRecord(sample);
    OpLogBatchRecord decoded;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &decoded));
    const size_t id_width =
        std::to_string(std::numeric_limits<uint64_t>::max()).size();
    const size_t checksum_width =
        std::to_string(std::numeric_limits<uint32_t>::max()).size();
    const size_t limit = encoded.size() + 3 * (id_width - 1) + checksum_width -
                         std::to_string(decoded.checksum).size();

    for (const size_t max_entries : {1u, 3u}) {
        for (const size_t budget : {limit, limit - 1}) {
            SCOPED_TRACE(::testing::Message() << "max_entries=" << max_entries
                                              << ", budget=" << budget);
            FakeBatchWriter storage;
            OrderedOpLogWriter writer(
                {.max_entries_per_batch = max_entries,
                 .max_batch_record_bytes = budget},
                [&](const auto& batch, const auto& prefix) {
                    return storage.Write(batch, prefix);
                });
            writer.Start();
            auto group = writer.ReserveBatch(entries.size(), true);
            ASSERT_TRUE(group.has_value());
            auto committed =
                writer.CommitBatch(std::move(*group), entries, nullptr);
            if (budget == limit) {
                ASSERT_TRUE(committed.has_value());
                ASSERT_TRUE(storage.WaitForWrites(1));
                const auto batches = storage.Batches();
                ASSERT_EQ(1u, batches.size());
                ASSERT_EQ(2u, batches.front().entries.size());
                EXPECT_EQ(1u, batches.front().first_seq);
                EXPECT_EQ(2u, batches.front().last_seq);
                EXPECT_LE(EncodeOpLogBatchRecord(batches.front()).size(),
                          limit);
                writer.Stop();
                continue;
            }

            ASSERT_FALSE(committed.has_value());
            EXPECT_EQ(ErrorCode::INVALID_PARAMS, committed.error());
            EXPECT_TRUE(storage.Batches().empty());
            EXPECT_FALSE(writer.GetTerminalState().has_value());
            auto next = writer.Reserve();
            ASSERT_TRUE(next.has_value());
            auto pending =
                writer.Commit(std::move(*next), MakeEntry("after"), nullptr);
            ASSERT_TRUE(pending.has_value());
            EXPECT_EQ(1u, pending->sequence_id());
            writer.Stop();
        }
    }
}

class RepairRecordIsolationTest : public ::testing::TestWithParam<size_t> {};

TEST_P(RepairRecordIsolationTest,
       OversizeGroupStartsNewRecordInsteadOfMergingPendingEntries) {
    const size_t group_size = GetParam();
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 3},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    storage.BlockWrites();
    UnblockWritesOnExit unblock_on_exit(storage);
    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("first"), [](const auto&) {})
            .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    // The second normal entry stays queued behind the blocked write.
    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(
        writer
            .Commit(std::move(*second), MakeEntry("second"), [](const auto&) {})
            .has_value());

    // Reserve the trailing slot before the oversize group; the group
    // consumes the remaining admission budget while it is pending.
    auto after = writer.Reserve();
    ASSERT_TRUE(after.has_value());

    auto group = writer.ReserveBatch(group_size, /*allow_oversize=*/true);
    ASSERT_TRUE(group.has_value());
    std::vector<OpLogEntry> entries;
    for (size_t i = 0; i < group_size; ++i) {
        entries.push_back(MakeEntry("group" + std::to_string(i)));
    }
    ASSERT_TRUE(writer
                    .CommitBatch(std::move(*group), std::move(entries),
                                 [](const auto&) {})
                    .has_value());
    auto stacked = writer.ReserveBatch(1, /*allow_oversize=*/true);
    ASSERT_FALSE(stacked.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, stacked.error());
    auto normal = writer.Reserve();
    ASSERT_FALSE(normal.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, normal.error());

    // A trailing normal entry committed after the group must not be appended
    // to the group's record.
    ASSERT_TRUE(
        writer.Commit(std::move(*after), MakeEntry("after"), [](const auto&) {})
            .has_value());

    // After the first two writes, hold the repair write in flight. Its slot is
    // available as soon as the group seals, not only when it becomes durable.
    storage.BlockAfterWrites(2);
    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForAttempts(3));
    ASSERT_TRUE(storage.WaitForBlockedWrite());
    auto next_group = writer.ReserveBatch(1, /*allow_oversize=*/true);
    ASSERT_TRUE(next_group.has_value());
    writer.Abort(std::move(*next_group));
    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(4));
    const auto batches = storage.Batches();
    ASSERT_EQ(4u, batches.size());
    EXPECT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("first", batches[0].entries[0].object_key);
    EXPECT_EQ(1u, batches[1].entries.size());
    EXPECT_EQ("second", batches[1].entries[0].object_key);
    ASSERT_EQ(group_size, batches[2].entries.size());
    EXPECT_EQ("group0", batches[2].entries[0].object_key);
    EXPECT_EQ(3u, batches[2].first_seq);
    EXPECT_EQ(2 + group_size, batches[2].last_seq);
    EXPECT_EQ(1u, batches[3].entries.size());
    EXPECT_EQ("after", batches[3].entries[0].object_key);
    EXPECT_EQ(3 + group_size, batches[3].first_seq);
    writer.Stop();
}

INSTANTIATE_TEST_SUITE_P(AboveAndBelowCountCap, RepairRecordIsolationTest,
                         ::testing::Values(5u, 2u));

TEST(OrderedOpLogWriterAdmissionTest, CommitBatchRejectsSlotMismatch) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto reservation = writer.ReserveBatch(2);
    ASSERT_TRUE(reservation.has_value());
    std::vector<OpLogEntry> entries;
    entries.push_back(MakeEntry("only_one"));
    auto pending = writer.CommitBatch(std::move(*reservation),
                                      std::move(entries), [](const auto&) {});
    ASSERT_FALSE(pending.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, pending.error());

    // The rejected reservation released its slots, so admission still works.
    auto next = writer.ReserveBatch(2);
    ASSERT_TRUE(next.has_value());
    writer.Abort(std::move(*next));
}

TEST_F(OrderedOpLogWriterAwaitTest, ZeroAndNegativeWaitsDoNotAffectAdmission) {
    CreateWriter();
    auto poll = writer_->AwaitDurable(1, std::chrono::milliseconds::zero());
    ExpectReadyResult(poll, ErrorCode::PERSISTENT_FAIL);
    auto invalid = writer_->AwaitDurable(1, std::chrono::milliseconds(-1));
    ExpectReadyResult(invalid, ErrorCode::INVALID_PARAMS);
    auto covered_invalid =
        writer_->AwaitDurable(0, std::chrono::milliseconds(-1));
    ExpectReadyResult(covered_invalid, ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(writer_->IsAccepting());
    auto covered = writer_->AwaitDurable(0, std::chrono::milliseconds::zero());
    ExpectReadyResult(covered, ErrorCode::OK);
}

TEST_F(OrderedOpLogWriterAwaitTest, VeryLargeTimeoutDoesNotOverflow) {
    CreateWriter();
    auto max_waiter =
        writer_->AwaitDurable(1, std::chrono::milliseconds::max());
    auto clamped_waiter = writer_->AwaitDurable(
        1, std::chrono::milliseconds::max() - std::chrono::milliseconds(1));
    // Also exercise an armed steady_timer with a very large in-range deadline.
    auto armed_long_waiter =
        writer_->AwaitDurable(1, std::chrono::hours(24 * 365 * 10));
    auto probe = writer_->AwaitDurable(2, std::chrono::milliseconds(1));
    ExpectResult(probe, ErrorCode::PERSISTENT_FAIL);
    ExpectPending(max_waiter);
    ExpectPending(clamped_waiter);
    ExpectPending(armed_long_waiter);
    writer_->Stop();
    ExpectResult(max_waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ExpectResult(clamped_waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ExpectResult(armed_long_waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, TimedWaitPropagatesLastRetryableError) {
    storage_.FailNextWrites(100000, ErrorCode::ETCD_OPERATION_ERROR);
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForAttempts(1));
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (writer_->LastError() != ErrorCode::ETCD_OPERATION_ERROR &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(writer_->LastError(), ErrorCode::ETCD_OPERATION_ERROR);
    auto poll = writer_->AwaitDurable(pending->sequence_id(),
                                      std::chrono::milliseconds::zero());
    ExpectReadyResult(poll, ErrorCode::ETCD_OPERATION_ERROR);
    auto timed = writer_->AwaitDurable(pending->sequence_id(),
                                       std::chrono::milliseconds(10));
    ExpectResult(timed, ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_FALSE(writer_->GetTerminalState().has_value());
    writer_->Stop();
}

TEST_F(OrderedOpLogWriterAwaitTest, TimedAndUntimedWaitsCompleteOnceOnSuccess) {
    storage_.BlockWrites();
    CreateWriter();
    writer_->Start();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    ASSERT_TRUE(storage_.WaitForBlockedWrite());
    auto timed =
        writer_->AwaitDurable(pending->sequence_id(), std::chrono::hours(1));
    auto untimed = writer_->AwaitDurable(pending->sequence_id());
    ReenterFromContinuation(timed);
    storage_.UnblockWrites();
    ExpectResult(timed, ErrorCode::OK);
    ExpectResult(untimed, ErrorCode::OK);
    writer_->Stop();
}

TEST_F(OrderedOpLogWriterAwaitTest, TimedContinuationCanStopWriter) {
    CreateWriter();
    auto timed = writer_->AwaitDurable(1, std::chrono::milliseconds(50));
    auto stopped = std::move(timed).thenValue([this](ErrorCode result) {
        writer_->Stop();
        return result;
    });
    ExpectResult(stopped, ErrorCode::PERSISTENT_FAIL);
    writer_->Stop();
}

TEST_F(OrderedOpLogWriterAwaitTest,
       TimedWaitReturnsPlainFutureWithoutImplicitExecutor) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());

    caller_executor_.emplace(1);
    struct CoroState {
        std::promise<std::thread::id> registered;
        std::promise<std::thread::id> resumed;
        std::promise<ErrorCode> completed;
    };
    auto await_coro = [](OrderedOpLogWriter& writer, uint64_t seq,
                         std::chrono::milliseconds timeout,
                         std::shared_ptr<CoroState> state)
        -> async_simple::coro::Lazy<ErrorCode> {
        auto future = writer.AwaitDurable(seq, timeout);
        EXPECT_EQ(future.getExecutor(), nullptr);
        state->registered.set_value(std::this_thread::get_id());
        auto error = co_await std::move(future);
        state->resumed.set_value(std::this_thread::get_id());
        co_return error;
    };
    auto launch = [&](uint64_t seq, std::chrono::milliseconds timeout) {
        auto state = std::make_shared<CoroState>();
        await_coro(*writer_, seq, timeout, state)
            .via(&*caller_executor_)
            .start([state](async_simple::Try<ErrorCode>&& result) {
                if (result.hasError()) {
                    state->completed.set_exception(result.getException());
                } else {
                    state->completed.set_value(result.value());
                }
            });
        return state;
    };

    auto ok_state = launch(pending->sequence_id(), std::chrono::hours(1));
    auto ok_reg_f = ok_state->registered.get_future();
    auto ok_res_f = ok_state->resumed.get_future();
    auto ok_done_f = ok_state->completed.get_future();
    ASSERT_EQ(ok_reg_f.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    auto to_state =
        launch(pending->sequence_id() + 1, std::chrono::milliseconds(10));
    auto to_reg_f = to_state->registered.get_future();
    auto to_res_f = to_state->resumed.get_future();
    auto to_done_f = to_state->completed.get_future();
    ASSERT_EQ(to_reg_f.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    ASSERT_EQ(to_done_f.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(to_done_f.get(), ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(to_res_f.get(), to_reg_f.get());

    storage_.UnblockWrites();
    ASSERT_EQ(ok_done_f.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(ok_done_f.get(), ErrorCode::OK);
    EXPECT_EQ(ok_res_f.get(), ok_reg_f.get());
    writer_->Stop();
}

TEST_F(OrderedOpLogWriterAwaitTest,
       BlockedTimeoutContinuationDoesNotDelayAnotherWait) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());

    const auto test_thread = std::this_thread::get_id();
    auto first = writer_
                     ->AwaitDurable(pending->sequence_id(),
                                    std::chrono::milliseconds(50))
                     .thenValue([this, test_thread](ErrorCode error) {
                         EXPECT_NE(std::this_thread::get_id(), test_thread);
                         if (std::this_thread::get_id() != test_thread) {
                             BlockCallback();
                         }
                         return error;
                     });
    ASSERT_TRUE(WaitForCallback());
    auto second = writer_->AwaitDurable(pending->sequence_id(),
                                        std::chrono::milliseconds(1));
    ExpectResult(second, ErrorCode::PERSISTENT_FAIL);
    ReleaseCallback();
    ExpectResult(first, ErrorCode::PERSISTENT_FAIL);
}

TEST_F(OrderedOpLogWriterAwaitTest,
       TimeoutContinuationCanSynchronouslyWaitForAnotherTimeout) {
    CreateWriter();
    auto first =
        writer_->AwaitDurable(1, std::chrono::milliseconds(50))
            .thenValue([this](ErrorCode error) {
                EXPECT_EQ(error, ErrorCode::PERSISTENT_FAIL);
                return writer_->AwaitDurable(1, std::chrono::milliseconds(1))
                    .get();
            });
    ExpectResult(first, ErrorCode::PERSISTENT_FAIL);
    // On failure, Stop releases the nested wait before joining the timer pool.
    writer_->Stop();
}

TEST_F(OrderedOpLogWriterAwaitTest,
       StopDoesNotWaitForBlockedCallerExecutorContinuation) {
    CreateWriter();
    writer_->Start();
    caller_executor_.emplace(1);
    auto first = writer_->AwaitDurable(1, std::chrono::milliseconds(50))
                     .via(&*caller_executor_)
                     .thenValue([this](ErrorCode error) {
                         BlockCallback();
                         return error;
                     });
    ASSERT_TRUE(WaitForCallback());
    std::promise<void> stopped;
    auto completion = stopped.get_future();
    std::thread stopping([&] {
        writer_->Stop();
        stopped.set_value();
    });
    const auto status = completion.wait_for(std::chrono::seconds(5));
    ReleaseCallback();
    stopping.join();
    EXPECT_EQ(status, std::future_status::ready);
    ExpectResult(first, ErrorCode::PERSISTENT_FAIL);
}

TEST_F(OrderedOpLogWriterAwaitTest, ConcurrentExternalStopCallersShareOneJoin) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    writer_->Start();
    ASSERT_TRUE(storage_.WaitForBlockedWrite());

    auto timed =
        writer_->AwaitDurable(pending->sequence_id(), std::chrono::hours(1));
    std::promise<void> go;
    auto ready = go.get_future().share();
    std::atomic<int> entered{0};
    auto stop_fn = [&] {
        ++entered;
        ready.wait();
        writer_->Stop();
    };
    std::thread t1(stop_fn);
    std::thread t2(stop_fn);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (entered.load() != 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_EQ(entered.load(), 2);
    go.set_value();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    storage_.UnblockWrites();
    t1.join();
    t2.join();
    ExpectResult(timed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, ShutdownContinuationCanReenterStop) {
    CreateWriter();
    auto waiter = writer_->AwaitDurable(1).thenValue([this](ErrorCode error) {
        writer_->Stop();
        return error;
    });
    writer_->Stop();
    ExpectResult(waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, DurabilityCanOvertakeExtractedDeadline) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "needs MOONCAKE_ENABLE_TEST_FAILPOINTS";
#endif
    storage_.BlockWrites();
    CreateWriter();
    PauseTimeouts();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    std::atomic<int> completions{0};
    auto timed =
        writer_
            ->AwaitDurable(pending->sequence_id(), std::chrono::milliseconds(1))
            .thenValue([&](ErrorCode error) {
                ++completions;
                BlockCallback();
                return error;
            });
    writer_->Start();
    ASSERT_TRUE(timeout_gate_->WaitForHit());
    storage_.UnblockWrites();
    ASSERT_TRUE(WaitForCallback());
    // The waiter has left the pending map, but is kept alive by the inline
    // success continuation. The extracted timer must not use its old position.
    ASSERT_TRUE(ResumeTimeouts());
    auto probe = writer_->AwaitDurable(pending->sequence_id() + 1,
                                       std::chrono::milliseconds(1));
    ExpectResult(probe, ErrorCode::PERSISTENT_FAIL);
    ReleaseCallback();
    ExpectResult(timed, ErrorCode::OK);
    // Stop joins the timer pool so the released timeout handler is guaranteed
    // to have exited before checking the completion count.
    writer_->Stop();
    EXPECT_EQ(completions.load(), 1);
}

TEST_F(OrderedOpLogWriterAwaitTest, TerminalStateCanOvertakeExtractedDeadline) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "needs MOONCAKE_ENABLE_TEST_FAILPOINTS";
#endif
    storage_.BlockWrites();
    storage_.FailNextWrites(1, ErrorCode::ETCD_TRANSACTION_FAIL);
    CreateWriter();
    PauseTimeouts();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    std::atomic<int> completions{0};
    auto timed =
        writer_
            ->AwaitDurable(pending->sequence_id(), std::chrono::milliseconds(1))
            .thenValue([&](ErrorCode error) {
                ++completions;
                return error;
            });
    writer_->Start();
    ASSERT_TRUE(timeout_gate_->WaitForHit());
    storage_.UnblockWrites();
    ExpectResult(timed, ErrorCode::ETCD_TRANSACTION_FAIL);
    ASSERT_TRUE(ResumeTimeouts());
    writer_->Stop();
    EXPECT_EQ(completions.load(), 1);
}

TEST_F(OrderedOpLogWriterAwaitTest, ReverseDeadlinesKeepOtherWaitersValid) {
    CreateWriter();
    auto untimed = writer_->AwaitDurable(1);
    std::vector<async_simple::Future<ErrorCode>> timed;
    for (int i = 16; i > 0; --i)
        timed.push_back(writer_->AwaitDurable(1, std::chrono::milliseconds(i)));
    for (auto& waiter : timed) ExpectResult(waiter, ErrorCode::PERSISTENT_FAIL);
    ExpectPending(untimed);
    writer_->Stop();
    ExpectResult(untimed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(OrderedOpLogWriterAwaitTest, DurableContinuationCanRequestStop) {
    storage_.BlockWrites();
    CreateWriter();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation);
    auto pending = writer_->Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending);
    auto waiter = writer_->AwaitDurable(pending->sequence_id())
                      .thenValue([this](ErrorCode error) {
                          writer_->Stop();
                          return error;
                      });
    auto later = writer_->AwaitDurable(pending->sequence_id() + 1);
    writer_->Start();
    storage_.UnblockWrites();
    ExpectResult(waiter, ErrorCode::OK);
    ExpectResult(later, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    writer_->Stop();
}

struct ScopedDeathTestStyle {
    std::string previous;
    explicit ScopedDeathTestStyle(const char* style)
        : previous(GTEST_FLAG_GET(death_test_style)) {
        GTEST_FLAG_SET(death_test_style, style);
    }
    ~ScopedDeathTestStyle() { GTEST_FLAG_SET(death_test_style, previous); }
};

TEST(OrderedOpLogWriterTimeoutTest, InlineContinuationCanRequestStop) {
    // Isolate in a child process so a self-join regression cannot crash the
    // test runner.
    ScopedDeathTestStyle death_style("threadsafe");
    ASSERT_EXIT(
        ([] {
            OrderedOpLogWriter writer(
                {}, [](const auto&, const auto&) { return ErrorCode::OK; });
            writer.Start();
            auto stopped = writer.AwaitDurable(1, std::chrono::milliseconds(50))
                               .thenValue([&](ErrorCode error) {
                                   writer.Stop();
                                   return error;
                               });
            try {
                if (std::move(stopped).get() != ErrorCode::PERSISTENT_FAIL)
                    std::_Exit(1);
            } catch (...) {
                std::_Exit(1);
            }
            writer.Stop();
            std::_Exit(0);
        }()),
        ::testing::ExitedWithCode(0), "");
}

TEST(OrderedOpLogWriterTimeoutTest, ConcurrentContinuationsCanStopWriter) {
    // Isolate in a child process so a concurrent-Stop deadlock or terminate
    // regression cannot abort the test runner.
    ScopedDeathTestStyle death_style("threadsafe");
    ASSERT_EXIT(
        ([] {
            FakeBatchWriter storage;
            storage.BlockWrites();
            OrderedOpLogWriter writer(
                {}, [&](const auto& batch, const auto& prefix) {
                    return storage.Write(batch, prefix);
                });
            auto reservation = writer.Reserve();
            auto pending =
                writer.Commit(std::move(*reservation), MakeEntry(), {});
            writer.Start();
            if (!storage.WaitForBlockedWrite()) std::_Exit(1);
            const auto main_thread = std::this_thread::get_id();
            std::promise<void> release;
            auto gate = release.get_future().share();
            std::atomic<int> entered{0}, finished{0};
            auto stop = [&](ErrorCode error) {
                if (std::this_thread::get_id() == main_thread) std::_Exit(2);
                ++entered;
                gate.wait();
                writer.Stop();
                ++finished;
                return error;
            };
            auto first = writer
                             .AwaitDurable(pending->sequence_id() + 1,
                                           std::chrono::milliseconds(50))
                             .thenValue(stop);
            auto second = writer
                              .AwaitDurable(pending->sequence_id() + 1,
                                            std::chrono::milliseconds(50))
                              .thenValue(stop);
            auto third =
                writer.AwaitDurable(pending->sequence_id()).thenValue(stop);
            storage.UnblockWrites();
            auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (entered != 3 && std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            if (entered != 3) std::_Exit(3);
            release.set_value();
            while (finished != 3 && std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            if (finished != 3) std::_Exit(4);
            writer.Stop();
            std::_Exit(0);
        }()),
        ::testing::ExitedWithCode(0), "");
}

TEST_F(OrderedOpLogWriterAwaitTest, StopDrainsMixedTimedAndUntimedWaiters) {
    for (bool start : {false, true}) {
        SCOPED_TRACE(start ? "started writer" : "writer before Start");
        CreateWriter();
        if (start) writer_->Start();
        std::atomic<int> first_count{0};
        std::atomic<int> second_count{0};
        auto first = writer_->AwaitDurable(1, std::chrono::hours(1))
                         .thenValue([&](ErrorCode error) {
                             ++first_count;
                             return error;
                         });
        auto second = writer_->AwaitDurable(2, std::chrono::hours(1))
                          .thenValue([&](ErrorCode error) {
                              ++second_count;
                              return error;
                          });
        auto untimed = writer_->AwaitDurable(3);

        writer_->Stop();
        writer_->Stop();
        ExpectResult(first, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        ExpectResult(second, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        ExpectResult(untimed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_EQ(first_count.load(), 1);
        EXPECT_EQ(second_count.load(), 1);
    }
}

TEST_F(OrderedOpLogWriterAwaitTest,
       RequestGracefulDrainKeepsHealthyCommitsAndAbortsRetry) {
    // 1. Healthy backend: admitted commits keep succeeding after graceful
    // drain until Stop() closes the writer.
    CreateWriter();
    writer_->Start();
    writer_->RequestGracefulDrain();
    EXPECT_TRUE(writer_->IsAccepting());
    std::promise<uint64_t> durable_cb;
    auto durable_cb_future = durable_cb.get_future();
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer_->Commit(std::move(*reservation),
                                   MakeEntry("healthy_after_drain"),
                                   [&](const OpLogEntry& entry) {
                                       durable_cb.set_value(entry.sequence_id);
                                   });
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer_->AwaitDurable(pending->sequence_id());
    ExpectResult(waiter, ErrorCode::OK);
    ASSERT_EQ(std::future_status::ready,
              durable_cb_future.wait_for(std::chrono::seconds(5)));
    EXPECT_EQ(pending->sequence_id(), durable_cb_future.get());
    writer_->Stop();

    // 2. Retryable backend error already in backoff: graceful drain escalates
    // immediately and wakes durability waiters.
    {
        std::promise<void> first_write_seen;
        std::atomic<int> write_calls{0};
        OrderedOpLogWriter retrying_writer(
            {}, [&](const OpLogBatchRecord&, const DurablePrefix&) {
                if (write_calls.fetch_add(1) == 0) {
                    first_write_seen.set_value();
                }
                return ErrorCode::ETCD_OPERATION_ERROR;
            });
        retrying_writer.Start();
        auto res = retrying_writer.Reserve();
        ASSERT_TRUE(res.has_value());
        auto committed =
            retrying_writer.Commit(std::move(*res), MakeEntry("retry_k"), {});
        ASSERT_TRUE(committed.has_value());
        auto retry_waiter =
            retrying_writer.AwaitDurable(committed->sequence_id());
        ASSERT_EQ(
            std::future_status::ready,
            first_write_seen.get_future().wait_for(std::chrono::seconds(5)));
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (retrying_writer.IsAccepting() &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_FALSE(retrying_writer.IsAccepting());

        retrying_writer.RequestGracefulDrain();
        ExpectResult(retry_waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        retrying_writer.Stop();
    }

    // 3. In-flight write fails with a retryable error after graceful drain is
    // requested: escalates immediately without entering retry backoff.
    {
        std::promise<void> entered_write;
        std::promise<void> release_write;
        auto release_future = release_write.get_future();
        std::atomic<int> write_calls{0};
        OrderedOpLogWriter failing_writer(
            {}, [&](const OpLogBatchRecord&, const DurablePrefix&) {
                if (write_calls.fetch_add(1) == 0) {
                    entered_write.set_value();
                    release_future.wait();
                }
                return ErrorCode::ETCD_OPERATION_ERROR;
            });
        failing_writer.Start();
        auto res = failing_writer.Reserve();
        ASSERT_TRUE(res.has_value());
        auto committed =
            failing_writer.Commit(std::move(*res), MakeEntry("inflight_k"), {});
        ASSERT_TRUE(committed.has_value());
        auto inflight_waiter =
            failing_writer.AwaitDurable(committed->sequence_id());
        ASSERT_EQ(std::future_status::ready,
                  entered_write.get_future().wait_for(std::chrono::seconds(5)));

        failing_writer.RequestGracefulDrain();
        EXPECT_TRUE(failing_writer.IsAccepting());
        release_write.set_value();
        ExpectResult(inflight_waiter, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_FALSE(failing_writer.IsAccepting());
        failing_writer.Stop();
        EXPECT_EQ(1, write_calls.load());
    }
}

}  // namespace mooncake::test
