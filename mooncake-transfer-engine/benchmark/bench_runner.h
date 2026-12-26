// Copyright 2025 KVCache.AI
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

#ifndef BENCH_RUNNER_H
#define BENCH_RUNNER_H

#include "utils.h"

#include <algorithm>
#include <cstdlib>
#include <deque>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace mooncake {
namespace tent {
enum class IntentType : int;

// Exit status of a block/batch sweep: success only if at least one point ran
// and none of them failed. A sweep that skipped every point measured nothing
// and must not look like a pass.
inline int sweepExitStatus(bool interrupted, bool ran_any) {
    return interrupted || !ran_any ? EXIT_FAILURE : EXIT_SUCCESS;
}

struct PendingTransfer {
    uint64_t batch_id = 0;
    uint64_t block_size = 0;
    uint64_t batch_size = 0;
    XferBenchTimer timer;
    uint64_t submit_ns = 0;
};

class InflightWindow {
   public:
    struct Entry {
        size_t slot;
        bool write_phase;
        PendingTransfer transfer;
    };

    explicit InflightWindow(size_t depth) : depth_(depth) {
        LOG_ASSERT(depth > 0);
    }

    bool full() const { return entries_.size() >= depth_; }
    bool empty() const { return entries_.empty(); }
    size_t nextSlot() const { return issued_ % depth_; }
    bool nextInWritePhase() const { return (issued_ / depth_) % 2 == 0; }

    void push(PendingTransfer transfer) {
        entries_.push_back(
            {nextSlot(), nextInWritePhase(), std::move(transfer)});
        ++issued_;
    }

    Entry pop() {
        Entry entry = std::move(entries_.front());
        entries_.pop_front();
        return entry;
    }

   private:
    size_t depth_;
    uint64_t issued_ = 0;
    std::deque<Entry> entries_;
};

// How long a stopped run keeps waiting for batches already handed to the
// transports before abandoning them. A second SIGINT still exits immediately.
inline constexpr uint64_t kStopDrainTimeoutNs = 5ull * 1000 * 1000 * 1000;

// Backend-independent parts of a benchmark runner: the initiator worker pool,
// stop/abort state, and the thread-to-target layout. Backends open targets,
// own the buffers, and issue transfers.
class BenchRunner {
   public:
    // Installs the SIGINT/SIGTERM handlers.
    BenchRunner();
    virtual ~BenchRunner() = default;

    BenchRunner(const BenchRunner&) = delete;
    BenchRunner& operator=(const BenchRunner&) = delete;

    virtual void pinThread(int thread_id) = 0;

    virtual int runTarget() = 0;

    // Opens the target segments, then calls startWorkers().
    virtual int startInitiator(int num_threads) = 0;

    // Joins the workers started by startInitiator().
    void stopInitiator();

    // Runs func(thread_id) on every worker and returns once all of them have
    // returned, including after a failed transfer or a stop request, so func
    // may capture the caller's stack. Returns 0 only if every call returned 0
    // and the run is still running().
    int runInitiatorTasks(const std::function<int(int /* thread_id */)>& func);

    virtual std::string getSegmentName() const = 0;

    // Start of worker thread_id's `stride`-byte region in its local buffer,
    // or nullopt if the region does not fit in that buffer.
    virtual std::optional<uint64_t> getLocalBufferBase(
        int thread_id, uint64_t stride) const = 0;

    size_t getTargetCount() const {
        return std::max<size_t>(target_handles_.size(), 1);
    }

    size_t getTargetIndex(int thread_id) const;

    uint64_t getTargetSegmentId(int thread_id) const;

    // Start of worker thread_id's `window`-byte region in its target buffer,
    // after --target_offset and --target_gpu_id, or nullopt if the region
    // does not fit in that buffer or in --target_range_size.
    virtual std::optional<uint64_t> getTargetBufferBase(
        int thread_id, uint64_t window) const = 0;

    // Returns elapsed microseconds on success, or a negative value if the
    // transfer failed or the run stopped. Implementations must not call
    // exit() from worker threads; use noteTransferFailed() instead.
    virtual double runSingleTransfer(
        uint64_t local_addr, uint64_t target_id, uint64_t target_addr,
        uint64_t block_size, uint64_t batch_size, OpCode opcode,
        uint64_t deadline_ns, IntentType intent_type,
        const uint64_t* block_offsets = nullptr) = 0;

    virtual std::optional<PendingTransfer> startTransfer(
        uint64_t local_addr, uint64_t target_id, uint64_t target_addr,
        uint64_t block_size, uint64_t batch_size, OpCode opcode,
        uint64_t deadline_ns, IntentType intent_type,
        const uint64_t* block_offsets = nullptr) = 0;
    virtual double finishTransfer(PendingTransfer& pending) = 0;

    // True once SIGINT or SIGTERM has been received. Never reset.
    static bool stopRequested() noexcept;

   protected:
    // False after a stop request or a failed transfer. Transfers should not
    // start, and should give up waiting once the transports are done with
    // their buffers.
    bool running() const noexcept {
        return !aborted_.load(std::memory_order_relaxed) && !stopRequested();
    }

    // Ends the run from a worker thread. The remaining workers see
    // running() == false and return; runInitiatorTasks() then fails.
    void noteTransferFailed() noexcept {
        aborted_.store(true, std::memory_order_relaxed);
    }

    bool stopDrainExpired(uint64_t now_ns) noexcept {
        uint64_t stopped_ns = 0;
        if (stop_seen_ns_.compare_exchange_strong(stopped_ns, now_ns)) {
            return false;
        }
        return now_ns > stopped_ns && now_ns - stopped_ns > kStopDrainTimeoutNs;
    }

    void startWorkers(int num_threads);

    // Index of this worker among the workers that share its target, shifted
    // by --target_gpu_id so target buffers are used round-robin from there.
    int localTargetThreadId(int thread_id) const;

    // base + slot * bytes if the slot-th `bytes`-sized region fits in
    // [base, base + length), else nullopt.
    static std::optional<uint64_t> slotAddress(uint64_t base, uint64_t length,
                                               uint64_t bytes, uint64_t slot);

    // slotAddress() for a target buffer: regions start after --target_offset
    // and must also fit in --target_range_size.
    static std::optional<uint64_t> targetSlotAddress(uint64_t base,
                                                     uint64_t length,
                                                     uint64_t bytes,
                                                     uint64_t slot);

    // Opened target segments, in --target_seg_name order.
    std::vector<uint64_t> target_handles_;

   private:
    void workerLoop(int thread_id);

    std::vector<std::thread> threads_;
    std::vector<std::function<int(int)>> tasks_;
    std::mutex mtx_;
    std::condition_variable cv_task_;
    std::condition_variable cv_done_;
    int pending_ = 0;
    bool shutdown_ = false;
    bool task_failed_ = false;
    std::atomic<bool> aborted_{false};
    std::atomic<uint64_t> stop_seen_ns_{0};
};

}  // namespace tent
}  // namespace mooncake

#endif  // BENCH_RUNNER_H
