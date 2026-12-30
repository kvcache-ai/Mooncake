// Copyright 2026 KVCache.AI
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

#include "bench_runner.h"

#include <glog/logging.h>
#include <signal.h>
#include <unistd.h>

#include <cstdlib>
#include <cstring>
#include <random>

namespace mooncake {
namespace tent {

namespace {

std::atomic<bool> g_stop_requested{false};
static_assert(std::atomic<bool>::is_always_lock_free,
              "the signal handler needs a lock-free flag");

void writeStderr(const char* msg, size_t len) {
    ssize_t rc = write(STDERR_FILENO, msg, len);
    (void)rc;
}

// Only async-signal-safe calls: a lock-free atomic, write(2), and _exit(2).
void onStopSignal(int) {
    if (g_stop_requested.exchange(true)) {
        static const char kMsg[] = "tebench: second signal, exiting now\n";
        writeStderr(kMsg, sizeof(kMsg) - 1);
        _exit(EXIT_FAILURE);
    }
    static const char kMsg[] =
        "tebench: stopping; send the signal again to exit immediately\n";
    writeStderr(kMsg, sizeof(kMsg) - 1);
}

}  // namespace

BenchRunner::BenchRunner() {
    struct sigaction action{};
    action.sa_handler = onStopSignal;
    sigemptyset(&action.sa_mask);
    action.sa_flags = SA_RESTART;
    sigaction(SIGINT, &action, nullptr);
    sigaction(SIGTERM, &action, nullptr);
}

bool BenchRunner::stopRequested() noexcept {
    return g_stop_requested.load(std::memory_order_relaxed);
}

void BenchRunner::startWorkers(int num_threads) {
    LOG_ASSERT(threads_.empty()) << "workers already started";
    shutdown_ = false;
    tasks_.assign(num_threads, nullptr);
    threads_.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i)
        threads_.emplace_back(&BenchRunner::workerLoop, this, i);
}

void BenchRunner::stopInitiator() {
    {
        std::lock_guard<std::mutex> lk(mtx_);
        shutdown_ = true;
    }
    cv_task_.notify_all();
    for (auto& thread : threads_) thread.join();
    threads_.clear();
    tasks_.clear();
}

void BenchRunner::workerLoop(int thread_id) {
    std::unique_lock<std::mutex> lk(mtx_);
    while (true) {
        cv_task_.wait(lk, [&] { return shutdown_ || tasks_[thread_id]; });
        if (!tasks_[thread_id]) return;
        std::function<int(int)> task;
        std::swap(task, tasks_[thread_id]);
        lk.unlock();
        const int rc = task(thread_id);
        lk.lock();
        if (rc != 0) task_failed_ = true;
        if (--pending_ == 0) cv_done_.notify_all();
    }
}

int BenchRunner::runInitiatorTasks(
    const std::function<int(int /* thread_id */)>& func) {
    std::unique_lock<std::mutex> lk(mtx_);
    for (auto& task : tasks_) task = func;
    pending_ = static_cast<int>(tasks_.size());
    task_failed_ = false;
    cv_task_.notify_all();
    cv_done_.wait(lk, [&] { return pending_ == 0; });
    return (task_failed_ || !running()) ? -1 : 0;
}

int BenchRunner::checkWriteLayout(uint64_t local_addr, uint64_t target_id,
                                  uint64_t target_addr,
                                  const WriteLayout& layout) {
    // Bound scratch space even when a sparse target dwarfs the local buffer.
    const uint64_t chunk = std::min<uint64_t>(layout.source_span, 1 << 20);
    auto* local = reinterpret_cast<uint8_t*>(local_addr);
    auto contiguous = [&](uint64_t offset, uint64_t bytes, OpCode op) {
        return runSingleTransfer(local_addr, target_id, target_addr + offset,
                                 bytes, 1, op, 0, {});
    };
    std::memset(local, 0, chunk);
    for (uint64_t pos = 0; pos < layout.target_span;) {
        const auto n = std::min(chunk, layout.target_span - pos);
        if (contiguous(pos, n, WRITE) < 0) return -1;
        pos += n;
    }

    // Generate payload in target order, scattering it to the source. Reserve
    // 0 for holes and 255 for untouched source bytes and stale reads.
    auto sorted = layout.ranges;
    std::sort(sorted.begin(), sorted.end(), [](const auto& a, const auto& b) {
        return a.target_offset < b.target_offset;
    });
    std::minstd_rand rng;
    auto next = [&]() { return static_cast<uint8_t>(1 + rng() % 254); };
    std::memset(local, 255, layout.source_span);
    for (const auto& r : sorted)
        std::generate_n(local + r.source_offset, r.length, next);
    if (runSingleTransfer(local_addr, target_id, target_addr, 0,
                          layout.ranges.size(), WRITE, 0, {},
                          {nullptr, layout.ranges.data()}) < 0)
        return -1;

    // A READ with the same mapping could undo a misplaced WRITE. Instead
    // read linearly, regenerating the expected stream across chunk boundaries.
    rng.seed();
    std::vector<uint8_t> expected(chunk);
    auto it = sorted.begin();
    for (uint64_t pos = 0; pos < layout.target_span;) {
        const auto n = std::min(chunk, layout.target_span - pos);
        std::memset(local, 255, n);
        if (contiguous(pos, n, READ) < 0) return -1;
        std::fill_n(expected.begin(), n, 0);
        while (it != sorted.end() && it->target_offset < pos + n) {
            const auto begin = std::max(pos, it->target_offset);
            const auto end = it->target_offset + it->length;
            std::generate_n(expected.data() + (begin - pos),
                            std::min(end, pos + n) - begin, next);
            if (end > pos + n) break;
            ++it;
        }
        const auto diff = std::mismatch(local, local + n, expected.begin());
        if (diff.first != local + n) {
            LOG(ERROR) << "WRITE layout mismatch at target offset "
                       << pos + (diff.first - local);
            return -1;
        }
        pos += n;
    }
    return 0;
}

size_t BenchRunner::getTargetIndex(int thread_id) const {
    LOG_ASSERT(!target_handles_.empty());
    return static_cast<size_t>(thread_id) % target_handles_.size();
}

int BenchRunner::localTargetThreadId(int thread_id) const {
    LOG_ASSERT(!target_handles_.empty());
    return std::max(0, XferBenchConfig::target_gpu_id) +
           thread_id / static_cast<int>(target_handles_.size());
}

uint64_t BenchRunner::getTargetSegmentId(int thread_id) const {
    return target_handles_[getTargetIndex(thread_id)];
}

std::optional<uint64_t> BenchRunner::slotAddress(uint64_t base, uint64_t length,
                                                 uint64_t bytes,
                                                 uint64_t slot) {
    // An empty region is always valid and always starts at base.
    if (bytes == 0) return base;
    const uint64_t offset = checkedMul(bytes, slot, "buffer slot offset");
    if (!rangeContains(offset, bytes, length)) return std::nullopt;
    return checkedAdd(base, offset, "buffer slot address");
}

std::optional<uint64_t> BenchRunner::targetSlotAddress(uint64_t base,
                                                       uint64_t length,
                                                       uint64_t bytes,
                                                       uint64_t slot) {
    if (XferBenchConfig::target_range_size != 0 &&
        !slotAddress(0, XferBenchConfig::target_range_size, bytes, slot)) {
        return std::nullopt;
    }
    if (XferBenchConfig::target_offset > length) return std::nullopt;
    return slotAddress(
        checkedAdd(base, XferBenchConfig::target_offset, "target address"),
        length - XferBenchConfig::target_offset, bytes, slot);
}

}  // namespace tent
}  // namespace mooncake
