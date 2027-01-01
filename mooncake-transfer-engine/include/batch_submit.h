// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <concepts>
#include <condition_variable>
#include <cstdlib>
#include <cstdint>
#include <limits>
#include <exception>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <glog/logging.h>

namespace mooncake {

// A caller can use this before publishing sub-batches to preserve the legacy
// path for overlapping destinations. The common ordered case allocates no
// storage; shuffled input needs one interval index, never payload copies.
template <class Addresses, class Lengths>
    requires std::unsigned_integral<typename Addresses::value_type> &&
             std::unsigned_integral<typename Lengths::value_type>
bool independentTransferDestinations(const Addresses& addresses,
                                     const Lengths& lengths) {
    using Address = typename Addresses::value_type;
    if (addresses.size() != lengths.size()) return false;
    bool ordered = true;
    Address previous_end = 0;
    for (size_t i = 0; i < addresses.size(); ++i) {
        if (lengths[i] == 0 ||
            lengths[i] > std::numeric_limits<Address>::max() - addresses[i])
            return false;
        if (i && addresses[i] < previous_end) ordered = false;
        previous_end = addresses[i] + lengths[i];
    }
    if (ordered) return true;
    std::vector<std::pair<Address, Address>> intervals;
    intervals.reserve(addresses.size());
    for (size_t i = 0; i < addresses.size(); ++i)
        intervals.emplace_back(addresses[i], addresses[i] + lengths[i]);
    std::sort(intervals.begin(), intervals.end());
    for (size_t i = 1; i < intervals.size(); ++i)
        if (intervals[i].first < intervals[i - 1].second) return false;
    return true;
}

enum class BatchTransferStage {
    None,
    Build,
    Allocate,
    Submit,
    Progress,
    Collect,
    Execute
};
enum class BatchTransferStop {
    None,
    TransferFailure,
    OperationError,
    Deadline,
    Shutdown
};

struct BatchTransferInfo {
    bool submit_failed = false;
    bool retryable = false;
    bool all_drained = true;
    BatchTransferStage error_stage = BatchTransferStage::None;
    BatchTransferStop stop_reason = BatchTransferStop::None;
    std::string release_error;

    // Check the operation Status separately. A successful call can still
    // report failed descriptors or a deadline reached before completion.
    [[nodiscard]] bool allCompleted(std::span<const uint8_t> states,
                                    uint8_t completed_state) const {
        return !submit_failed && all_drained && release_error.empty() &&
               error_stage == BatchTransferStage::None &&
               stop_reason == BatchTransferStop::None &&
               std::all_of(states.begin(), states.end(),
                           [completed_state](uint8_t state) {
                               return state == completed_state;
                           });
    }
};

// A bounded, engine-owned executor for independent synchronous sub-batches.
// All callbacks finish before execute() returns. Native cleanup follows the
// ordinary batch contract, including deferred cleanup on failure or timeout.
class BatchSubmitExecutor {
   public:
    using Clock = std::chrono::steady_clock;
    using StopReason = BatchTransferStop;
    struct Result {
        int code = 0;
        std::string error;
        bool submit_failed = false;
        bool retryable = false;
        static Result OK() { return {0, {}}; }
        static Result Error(std::string error) {
            return {kError, std::move(error)};
        }
        static Result SubmitError(std::string error) {
            auto result = Error(std::move(error));
            result.submit_failed = true;
            return result;
        }
        static Result TransferError(std::string error) {
            auto result = Error(std::move(error));
            result.retryable = true;
            return result;
        }
        static Result Canceled(std::string error = {}) {
            return {kCanceled, std::move(error)};
        }
        bool ok() const { return code == 0; }
        bool isCanceled() const { return code == kCanceled; }

       private:
        static constexpr int kError = -1;
        static constexpr int kCanceled = -2;
    };
    struct Range {
        size_t index;
        size_t begin;
        size_t end;
    };
    struct ParentBatch;
    using Work = std::function<Result(Range, ParentBatch&)>;

    // One attempt owns all ranges. Each callback writes just its own
    // SubBatch and output slice. Only the caller reads them after joining.
    struct ParentBatch {
        enum class TransferState { NotSubmitted, MayBeInFlight, Drained };
        struct SubBatch {
            TransferState transfer_state = TransferState::NotSubmitted;
            Result result;
            BatchTransferStage error_stage = BatchTransferStage::None;
            std::string secondary_errors, release_error;
        };

        ParentBatch(size_t count, Clock::time_point until,
                    std::span<uint8_t> output, Work function)
            : deadline(until),
              states(output),
              sub_batches(count),
              work(std::move(function)),
              remaining_sub_batches(count) {}

        Clock::time_point deadline;
        Clock::time_point drain_deadline = Clock::time_point::max();
        std::span<uint8_t> states;
        std::vector<SubBatch> sub_batches;
        Work work;
        std::atomic<bool> stop_submissions{false};
        std::atomic<bool> cancel_in_flight{false};
        std::atomic<bool> shutdown{false};
        std::mutex mutex;
        std::condition_variable finished;
        size_t remaining_sub_batches;

        // A transfer failure stops submissions. Accepted siblings can
        // still complete normally unless shutdown, deadline or an API
        // error requires cancellation.
        bool submissionStopped() const {
            return stop_submissions.load(std::memory_order_acquire) ||
                   expired();
        }
        bool expired() const {
            return shutdown.load(std::memory_order_acquire) ||
                   Clock::now() >= deadline;
        }
        void stopSubmissions() {
            stop_submissions.store(true, std::memory_order_release);
        }
        Clock::time_point beginDrain() {
            stopSubmissions();
            std::lock_guard<std::mutex> lock(mutex);
            // A blocking submit or poll may already have outlasted the
            // transfer deadline. Start one shared budget on first drain.
            if (drain_deadline == Clock::time_point::max())
                drain_deadline = Clock::now() + std::chrono::milliseconds(600);
            cancel_in_flight.store(true, std::memory_order_release);
            return drain_deadline;
        }

        void run(Range range) {
            auto& sub = sub_batches[range.index];
            if (submissionStopped()) {
                sub.result = Result::Canceled();
                return;
            }
            try {
                sub.result = work(range, *this);
            } catch (const std::exception& error) {
                beginDrain();
                sub.error_stage = BatchTransferStage::Build;
                sub.result = Result::Error(error.what());
            } catch (...) {
                beginDrain();
                sub.error_stage = BatchTransferStage::Build;
                sub.result =
                    Result::Error("Unknown batch construction exception");
            }
            if (!sub.result.ok()) stopSubmissions();
        }

        Result summarize(BatchTransferInfo& info) const;
    };

    struct Config {
        static constexpr size_t kMaxThreads = 32;
        size_t threads = 0;
        size_t min_descriptors = 4096;
        size_t max_parents = 16;

        static Config fromEnvironment() {
            Config config;
            config.applyEnvironmentOverrides();
            return config;
        }

        // Missing variables leave the engine's settings intact. Invalid
        // variables retain the original fallback to the built-in defaults.
        void applyEnvironmentOverrides() {
            applyOverrides(std::getenv("MC_BATCH_SUBMIT_THREADS"),
                           std::getenv("MC_BATCH_SUBMIT_MIN_SIZE"));
        }

        // TENT supplies its captured inputs and records which ones were valid.
        std::pair<bool, bool> applyOverrides(const char* workers,
                                             const char* minimum) {
            const Config defaults;
            return {read("MC_BATCH_SUBMIT_THREADS", workers, threads,
                         defaults.threads, 0, kMaxThreads),
                    read("MC_BATCH_SUBMIT_MIN_SIZE", minimum, min_descriptors,
                         defaults.min_descriptors, 1, SIZE_MAX)};
        }

       private:
        static bool read(const char* name, const char* value, size_t& out,
                         size_t fallback, size_t low, size_t high) {
            if (!value) return false;
            const std::string text(value);
            size_t parsed = 0;
            auto [end, ec] =
                std::from_chars(text.data(), text.data() + text.size(), parsed);
            if (ec != std::errc{} || end != text.data() + text.size() ||
                parsed < low || parsed > high) {
                LOG(WARNING)
                    << "Invalid " << name
                    << " environment value, using default " << fallback;
                out = fallback;
                return false;
            }
            out = parsed;
            return true;
        }
    };

    BatchSubmitExecutor() : BatchSubmitExecutor(Config::fromEnvironment()) {}

    explicit BatchSubmitExecutor(Config config) : config_(config) {
        if (config.threads > Config::kMaxThreads ||
            config.min_descriptors == 0 || config.max_parents == 0)
            throw std::invalid_argument("Invalid batch submit config");
        try {
            for (size_t i = 0; i < config_.threads; ++i)
                threads_.emplace_back([this] { worker(); });
        } catch (...) {
            shutdown();
            throw;
        }
    }

    ~BatchSubmitExecutor() { shutdown(); }
    BatchSubmitExecutor(const BatchSubmitExecutor&) = delete;
    BatchSubmitExecutor& operator=(const BatchSubmitExecutor&) = delete;

    bool eligible(size_t count) const {
        return config_.threads != 0 && count >= config_.min_descriptors;
    }
    const Config& config() const { return config_; }

    static std::vector<Range> partition(size_t count, size_t threads) {
        std::vector<Range> ranges;
        const size_t k = std::min(count, threads);
        ranges.reserve(k);
        // Quotient/remainder form of floor(i*N/K), without i*N overflow.
        for (size_t i = 0; i < k; ++i) {
            auto boundary = [=](size_t j) {
                return j * (count / k) + j * (count % k) / k;
            };
            ranges.push_back({i, boundary(i), boundary(i + 1)});
        }
        return ranges;
    }

    Result execute(size_t count, Clock::time_point deadline, Work work,
                   std::span<uint8_t> states = {},
                   BatchTransferInfo* out_info = nullptr) {
        BatchTransferInfo ignored;
        auto& info = out_info ? *out_info : ignored;
        info = {};
        if (!eligible(count) || active_executor_ == this) {
            info.error_stage = BatchTransferStage::Build;
            info.stop_reason = StopReason::OperationError;
            return Result::Error(
                active_executor_ == this
                    ? "Recursive batch submission would deadlock"
                    : "Batch submit executor not eligible");
        }
        auto ranges = partition(count, config_.threads);
        auto parent = std::make_shared<ParentBatch>(ranges.size(), deadline,
                                                    states, std::move(work));
        // Build every job before publishing any: allocation failure cannot
        // leave a partially published parent with an unpayable completion
        // count.
        std::list<Job> pending;
        for (auto range : ranges) pending.push_back({parent, range});
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (!admission_.wait_until(lock, deadline, [&] {
                    return stopping_ || parents_.size() < config_.max_parents;
                })) {
                info.stop_reason = StopReason::Deadline;
                return Result::Error("Parallel batch admission timed out");
            }
            if (stopping_) {
                info.stop_reason = StopReason::Shutdown;
                return Result::Error("Batch submit executor is shutting down");
            }
            parents_.push_back(parent);
            jobs_.splice(jobs_.end(), pending);
        }
        ready_.notify_all();
        bool timed_out;
        {
            std::unique_lock<std::mutex> lock(parent->mutex);
            timed_out = !parent->finished.wait_until(lock, deadline, [&] {
                return parent->remaining_sub_batches == 0;
            });
        }
        if (timed_out) {
            parent->stopSubmissions();
            cancelQueued(parent);
            std::unique_lock<std::mutex> lock(parent->mutex);
            // Dequeued jobs still own caller input until their callbacks end.
            parent->finished.wait(
                lock, [&] { return parent->remaining_sub_batches == 0; });
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            parents_.remove(parent);
        }
        admission_.notify_one();
        idle_.notify_all();
        return parent->summarize(info);
    }

    void shutdown() {
        // Engine lifecycle must serialize shutdown/destruction. execute()
        // callers may still be waiting; their callbacks must all finish.
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
            for (auto& parent : parents_) {
                parent->stopSubmissions();
                parent->shutdown.store(true, std::memory_order_release);
            }
        }
        ready_.notify_all();
        admission_.notify_all();
        for (auto& thread : threads_)
            if (thread.joinable()) thread.join();
        std::unique_lock<std::mutex> lock(mutex_);
        idle_.wait(lock, [&] { return parents_.empty(); });
    }

   private:
    struct Job {
        std::shared_ptr<ParentBatch> parent;
        Range range;
    };

    static void finishJob(const Job& job) {
        auto& parent = *job.parent;
        std::lock_guard<std::mutex> lock(parent.mutex);
        if (--parent.remaining_sub_batches == 0) parent.finished.notify_one();
    }

    void cancelQueued(const std::shared_ptr<ParentBatch>& parent) {
        std::list<Job> canceled;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (auto it = jobs_.begin(); it != jobs_.end();) {
                auto current = it++;
                if (current->parent == parent)
                    canceled.splice(canceled.end(), jobs_, current);
            }
        }
        // The queue lock gives either this caller or a worker each job, never
        // both. Settle without allocating error strings or holding the queue
        // lock; execute() supplies the timeout diagnostic after joining.
        for (const auto& job : canceled) {
            parent->sub_batches[job.range.index].result = Result::Canceled();
            finishJob(job);
        }
    }

    void worker() {
        active_executor_ = this;
        for (;;) {
            Job job;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                ready_.wait(lock, [&] { return stopping_ || !jobs_.empty(); });
                if (jobs_.empty()) break;
                job = std::move(jobs_.front());
                jobs_.pop_front();
            }
            job.parent->run(job.range);
            finishJob(job);
        }
        active_executor_ = nullptr;
    }

    inline static thread_local BatchSubmitExecutor* active_executor_ = nullptr;
    const Config config_;
    std::mutex mutex_;
    std::condition_variable ready_, admission_, idle_;
    bool stopping_ = false;
    std::list<Job> jobs_;
    std::list<std::shared_ptr<ParentBatch>> parents_;
    std::vector<std::thread> threads_;
};

inline BatchSubmitExecutor::Result BatchSubmitExecutor::ParentBatch::summarize(
    BatchTransferInfo& info) const {
    using Stage = BatchTransferStage;
    info = {};
    Result outcome = Result::OK();
    bool retryable = true;
    bool all_completed = true;
    std::string errors;
    for (size_t i = 0; i < sub_batches.size(); ++i) {
        const auto& sub = sub_batches[i];
        const auto& result = sub.result;
        all_completed &=
            sub.transfer_state == TransferState::Drained && result.ok();
        info.all_drained &= sub.transfer_state != TransferState::MayBeInFlight;
        info.submit_failed |= result.submit_failed;
        // A sibling canceled before submission neither masks a real error
        // nor disqualifies an otherwise retryable transfer.
        if (!result.ok()) {
            if (outcome.ok() || outcome.isCanceled()) outcome = result;
            if (!result.isCanceled()) retryable &= result.retryable;
        }
        if (!sub.release_error.empty())
            info.release_error += "sub-batch " + std::to_string(i) + ": " +
                                  sub.release_error + "; ";
        if (sub.error_stage == Stage::None) continue;
        errors += "sub-batch " + std::to_string(i) + ": " + result.error +
                  "; " + sub.secondary_errors;
        if (info.error_stage == Stage::None ||
            info.error_stage == Stage::Submit)
            info.error_stage = sub.error_stage;
    }
    if (!info.all_drained) {
        if (errors.empty() && !outcome.error.empty())
            errors = outcome.error + "; ";
        errors +=
            "the batch may still access src and dst, so do not reuse them";
        if (info.error_stage == Stage::None) info.error_stage = Stage::Collect;
    }
    if (!errors.empty()) outcome = Result::Error(std::move(errors));
    // Normal completion was checked at the terminal poll/collect. A delay
    // in release, joining workers or waking the caller cannot revoke it.
    if (all_completed && outcome.ok()) return outcome;
    if (Clock::now() >= deadline) {
        info.stop_reason = StopReason::Deadline;
        if (outcome.ok() || outcome.isCanceled())
            outcome = Result::Error("Parallel batch transfer timed out");
    } else if (shutdown.load(std::memory_order_acquire)) {
        info.stop_reason = StopReason::Shutdown;
        if (outcome.ok() || outcome.isCanceled())
            outcome = Result::Error("Batch submit executor is shutting down");
    } else if (info.error_stage != Stage::None) {
        info.stop_reason = StopReason::OperationError;
    } else if (!outcome.ok()) {
        info.stop_reason = StopReason::TransferFailure;
    }
    info.retryable = info.stop_reason == StopReason::TransferFailure &&
                     !outcome.isCanceled() && retryable && info.all_drained &&
                     !info.submit_failed;
    outcome.submit_failed = info.submit_failed;
    outcome.retryable = info.retryable;
    return outcome;
}

struct SubBatchProgress {
    bool terminal = false;
    bool success = false;
    std::string error;
    bool retryable = false;
    bool operation_failed = false;
};

// Only the backend operations differ between classic TE and TENT.
template <class Adapter>
BatchSubmitExecutor::Result runSubBatch(
    Adapter& adapter, BatchSubmitExecutor::ParentBatch& parent,
    BatchSubmitExecutor::Range range) {
    using Executor = BatchSubmitExecutor;
    using Stage = BatchTransferStage;
    using TransferState = Executor::ParentBatch::TransferState;
    auto& sub = parent.sub_batches[range.index];
    auto output = parent.states.subspan(range.begin, range.end - range.begin);
    Executor::Result result;
    // Keep a submit failure even if a later progress/collect API error
    // takes precedence for the array entry point.
    auto fail = [&](Stage stage, std::string message) {
        parent.beginDrain();
        if (sub.error_stage != Stage::None &&
            sub.error_stage != Stage::Submit) {
            sub.secondary_errors += message + "; ";
            return;
        }
        if (sub.error_stage == Stage::Submit)
            sub.secondary_errors += result.error + "; ";
        sub.error_stage = stage;
        result = result.submit_failed || stage == Stage::Submit
                     ? Executor::Result::SubmitError(std::move(message))
                     : Executor::Result::Error(std::move(message));
    };
    uint64_t polls = 0;
    // A successful terminal observation supersedes an earlier slice timeout.
    // Keep the actual states even if a blocking poll crossed the deadline.
    auto completion = [&] {
        return parent.expired() ? Executor::Result::Canceled()
                                : Executor::Result::OK();
    };
    auto failure = [&](const SubBatchProgress& progress) {
        const auto message = progress.error.empty()
                                 ? "Sub-batch transfer failed"
                                 : progress.error;
        return progress.retryable ? Executor::Result::TransferError(message)
                                  : Executor::Result::Error(message);
    };
    try {
        result = adapter.allocate();
        if (!result.ok()) {
            fail(Stage::Allocate, std::move(result.error));
            return result;
        }
        if (parent.submissionStopped()) {
            result = Executor::Result::Canceled();
        } else {
            // A failed submit can still leave some work on the transport.
            sub.transfer_state = TransferState::MayBeInFlight;
            result = adapter.submit();
            if (!result.ok()) fail(Stage::Submit, std::move(result.error));
        }
        while (sub.transfer_state == TransferState::MayBeInFlight &&
               !parent.cancel_in_flight.load(std::memory_order_acquire) &&
               !parent.expired()) {
            auto progress = adapter.poll();
            if (progress.operation_failed) {
                fail(Stage::Progress, std::move(progress.error));
                break;
            }
            if (progress.terminal) {
                if (progress.success) {
                    result = completion();
                    adapter.complete(output);
                    sub.transfer_state = TransferState::Drained;
                    break;
                }
                // Stop new submissions before potentially blocking cleanup.
                parent.stopSubmissions();
                result = failure(progress);
                progress = adapter.collect(output);
                if (progress.operation_failed) {
                    fail(Stage::Collect, std::move(progress.error));
                    break;
                }
                if (progress.terminal) {
                    sub.transfer_state = TransferState::Drained;
                    result =
                        progress.success ? completion() : failure(progress);
                    break;
                }
            }
            adapter.wait(polls++);
        }
    } catch (const std::exception& error) {
        fail(Stage::Execute, error.what());
    } catch (...) {
        fail(Stage::Execute, "Unknown synchronous batch exception");
    }
    if (sub.transfer_state == TransferState::MayBeInFlight) {
        const auto until = parent.beginDrain();
        if (result.ok()) result = Executor::Result::Canceled();
        try {
            adapter.cancel();
            for (;;) {
                auto progress = adapter.poll();
                if (progress.operation_failed) {
                    fail(Stage::Progress, std::move(progress.error));
                    break;
                }
                if (progress.terminal) {
                    progress = adapter.collect(output);
                    if (progress.operation_failed) {
                        fail(Stage::Collect, std::move(progress.error));
                        break;
                    }
                    if (progress.terminal) {
                        sub.transfer_state = TransferState::Drained;
                        break;
                    }
                }
                if (Executor::Clock::now() >= until) break;
                adapter.wait(polls++);
            }
        } catch (const std::exception& error) {
            fail(Stage::Execute, error.what());
        } catch (...) {
            fail(Stage::Execute, "Unknown batch drain exception");
        }
    }
    if (adapter.allocated()) {
        Executor::Result released;
        try {
            released = adapter.release();
        } catch (const std::exception& error) {
            released = Executor::Result::Error(error.what());
        } catch (...) {
            released =
                Executor::Result::Error("Unknown batch release exception");
        }
        if (!released.ok()) {
            sub.release_error = released.error;
            LOG(WARNING) << "Synchronous batch cleanup: " << released.error;
            if (result.ok() || result.isCanceled())
                result = std::move(released);
        }
    }
    return result;
}

}  // namespace mooncake
