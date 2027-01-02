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
#include "bench_config.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <future>
#include <thread>

#include <gtest/gtest.h>

namespace mooncake {
namespace tent {
namespace {

// Exercises only the worker pool; no transfers or buffers.
class FakeRunner : public BenchRunner {
   public:
    void pinThread(int) override {}
    int runTarget() override { return 0; }
    int startInitiator(int num_threads) override {
        startWorkers(num_threads);
        return 0;
    }
    std::string getSegmentName() const override { return "fake"; }
    std::optional<uint64_t> getLocalBufferBase(int, uint64_t) const override {
        return 0;
    }
    std::optional<uint64_t> getTargetBufferBase(int, uint64_t) const override {
        return 0;
    }
    double runSingleTransfer(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                             OpCode, uint64_t, IntentType,
                             BatchLayout = {}) override {
        return running() ? 1.0 : -1.0;
    }

    void failTransfer() { noteTransferFailed(); }
    bool isRunning() const { return running(); }

    // The slot helpers are protected; expose them for the layout tests.
    static std::optional<uint64_t> slot(uint64_t base, uint64_t length,
                                        uint64_t bytes, uint64_t slot_id) {
        return slotAddress(base, length, bytes, slot_id);
    }
    static std::optional<uint64_t> targetSlot(uint64_t base, uint64_t length,
                                              uint64_t bytes,
                                              uint64_t slot_id) {
        return targetSlotAddress(base, length, bytes, slot_id);
    }
};

class MemoryRunner : public FakeRunner {
   public:
    enum Fault {
        None,
        SwapTargets,
        WriteGap,
        SkipRead,
        FailTransfer
    } fault = None;
    double runSingleTransfer(uint64_t local, uint64_t, uint64_t remote,
                             uint64_t size, uint64_t count, OpCode op, uint64_t,
                             IntentType, BatchLayout batch) override {
        if (op == READ && fault == SkipRead) return 1;
        if (batch.ranges && fault == FailTransfer) return -1;
        for (size_t i = 0; i < count; ++i) {
            auto r = batch.at(i, size);
            if (batch.ranges && fault == SwapTargets && i < 2)
                r.target_offset = batch.ranges[1 - i].target_offset;
            auto* src = reinterpret_cast<uint8_t*>(local + r.source_offset);
            auto* dst = reinterpret_cast<uint8_t*>(remote + r.target_offset);
            if (op == READ) std::swap(src, dst);
            std::memcpy(dst, src, r.length);
        }
        if (batch.ranges && fault == WriteGap)
            reinterpret_cast<uint8_t*>(remote)[5] = 7;
        return 1;
    }
};

TEST(BenchRunnerTest, IndependentWriteReadbackChecksMappingGapsAndGuards) {
    MemoryRunner runner;
    // A 12-byte scratch region splits the first range across two reads.
    const WriteLayout layout{{{0, 10, 4}, {8, 1, 4}, {4, 23, 3}}, 12, 26, 11};
    for (auto fault :
         {MemoryRunner::None, MemoryRunner::SwapTargets, MemoryRunner::WriteGap,
          MemoryRunner::SkipRead, MemoryRunner::FailTransfer}) {
        std::vector<uint8_t> local(14, 123), target(28, 123);
        runner.fault = fault;
        int rc = runner.checkWriteLayout(
            reinterpret_cast<uint64_t>(local.data() + 1), 1,
            reinterpret_cast<uint64_t>(target.data() + 1), layout);
        EXPECT_EQ(rc, fault == MemoryRunner::None ? 0 : -1) << fault;
        EXPECT_EQ(local.front(), 123);
        EXPECT_EQ(local.back(), 123);
        EXPECT_EQ(target.front(), 123);
        EXPECT_EQ(target.back(), 123);
    }
}

// Exercise the real measurement loop with a backend that can report success
// while skipping all or part of a READ.
class VerifiedReadRunner : public FakeRunner {
   public:
    enum Copy { Full, SkipFirst, SkipSecond, DropBlock, DropLastByte };
    static constexpr size_t kBlock = 16;

    VerifiedReadRunner(const AddressLayout& layout, Copy copy) : copy_(copy) {
        target_handles_ = {1};
        const auto base = reinterpret_cast<uint64_t>(remote_.data());
        fillOrVerifyLayoutRuns(base, kBlock, layout, stableDataSeed(base),
                               false);
        // Simulate a successful warmup without depending on wall-clock timing.
        local_ = remote_;
    }

    std::optional<uint64_t> getLocalBufferBase(int, uint64_t) const override {
        return reinterpret_cast<uint64_t>(local_.data());
    }
    std::optional<uint64_t> getTargetBufferBase(int, uint64_t) const override {
        return reinterpret_cast<uint64_t>(remote_.data());
    }

    double runSingleTransfer(uint64_t addr, uint64_t, uint64_t target,
                             uint64_t block, uint64_t count, OpCode op,
                             uint64_t, IntentType, BatchLayout batch) override {
        if (op != READ || block != kBlock || count != 2 || batch.ranges)
            return -1;
        // The gap between discrete blocks must survive the local fill.
        if (batch.offsets &&
            !std::equal(local_.begin() + kBlock, local_.begin() + 2 * kBlock,
                        remote_.begin() + kBlock)) {
            return -1;
        }
        ++reads;
        // Stop after two operations in this single-worker child process.
        if (reads == 2) XferBenchConfig::duration = 0;
        if ((reads == 1 && copy_ == SkipFirst) ||
            (reads == 2 && copy_ == SkipSecond)) {
            return 1.0;
        }
        for (size_t i = 0; i < count; ++i) {
            if (reads == 2 && copy_ == DropBlock && i == 0) continue;
            const auto range = batch.at(i, block);
            const bool shorten =
                reads == 2 && copy_ == DropLastByte && i == count - 1;
            std::memcpy(
                reinterpret_cast<void*>(addr + range.source_offset),
                reinterpret_cast<const void*>(target + range.target_offset),
                shorten ? range.length - 1 : range.length);
        }
        return 1.0;
    }

    int reads = 0;

   private:
    Copy copy_;
    std::array<uint8_t, 3 * kBlock> remote_{}, local_{};
};

// Run in a death-test child so the worker and flag changes are isolated.
void runVerifiedReads(const char* spec, VerifiedReadRunner::Copy copy) {
    using C = XferBenchConfig;
    C::loadFromFlags();
    C::target_seg_name = "fake";
    C::op_type = "read_verify";
    C::target_access = "fixed";
    C::addr_layout = spec;
    C::warmup_ms = 0;
    C::duration = 30;
    C::start_batch_size = C::max_batch_size = 2;
    C::start_block_size = C::max_block_size = VerifiedReadRunner::kBlock;
    OpMode mode;
    AddressLayout layout;
    std::string error;
    ASSERT_TRUE(parseOpMode(&mode, &error)) << error;
    ASSERT_TRUE(
        buildAddressLayout(spec, C::start_block_size, 2, &layout, &error))
        << error;
    VerifiedReadRunner runner(layout, copy);
    ASSERT_EQ(runner.startInitiator(1), 0);
    const int rc =
        processBatchSizes(runner, C::start_block_size, 2, 1, mode, {});
    runner.stopInitiator();
    std::_Exit(rc == 0 && runner.reads == 2 ? EXIT_SUCCESS : EXIT_FAILURE);
}

TEST(BenchRunnerDeathTest, ReadVerifyRequiresEveryReadToOverwriteThePayload) {
    using Runner = VerifiedReadRunner;
    for (const char* layout : {"contiguous", "1,1"}) {
        SCOPED_TRACE(layout);
        EXPECT_EXIT(runVerifiedReads(layout, Runner::Full),
                    ::testing::ExitedWithCode(0), "");
        for (auto fault : {Runner::SkipFirst, Runner::SkipSecond,
                           Runner::DropBlock, Runner::DropLastByte}) {
            SCOPED_TRACE(fault);
            EXPECT_EXIT(runVerifiedReads(layout, fault),
                        ::testing::KilledBySignal(SIGABRT),
                        "Inconsistent data detected");
        }
    }
}

TEST(BenchRunnerTest, RunsEveryTaskAndReusesThePool) {
    FakeRunner runner;
    ASSERT_EQ(runner.startInitiator(4), 0);
    std::atomic<int> calls{0};
    auto task = [&](int) {
        calls.fetch_add(1);
        return 0;
    };
    EXPECT_EQ(runner.runInitiatorTasks(task), 0);
    EXPECT_EQ(calls.load(), 4);
    EXPECT_EQ(runner.runInitiatorTasks(task), 0);
    EXPECT_EQ(calls.load(), 8);
    runner.stopInitiator();
}

TEST(BenchRunnerTest, PassesEachWorkerItsOwnThreadId) {
    FakeRunner runner;
    ASSERT_EQ(runner.startInitiator(8), 0);
    std::atomic<uint32_t> seen{0};
    EXPECT_EQ(runner.runInitiatorTasks([&](int thread_id) {
        seen.fetch_or(1u << thread_id);
        return 0;
    }),
              0);
    EXPECT_EQ(seen.load(), 0xffu);
    runner.stopInitiator();
}

// Regression test for the stack use-after-return: after one worker fails,
// runInitiatorTasks() must still wait for the others, because the task may
// capture the caller's stack (as processBatchSizes() does).
TEST(BenchRunnerTest, WaitsForEveryWorkerAfterAFailure) {
    FakeRunner runner;
    constexpr int kWorkers = 4;
    ASSERT_EQ(runner.startInitiator(kWorkers), 0);
    // Workers 1..3 stay blocked until `release`, so they are guaranteed to be
    // busy when worker 0 reports the failure, whatever the scheduling order.
    std::promise<void> failed, release;
    std::shared_future<void> released = release.get_future().share();
    std::atomic<int> finished{0};
    auto run = std::async(std::launch::async, [&] {
        return runner.runInitiatorTasks([&](int thread_id) {
            if (thread_id == 0) {
                runner.failTransfer();
                failed.set_value();
                return -1;
            }
            released.wait();
            finished.fetch_add(1);
            return 0;
        });
    });
    failed.get_future().wait();
    // A correct pool cannot return here: three workers are still blocked. The
    // old pool returned as soon as the failure was reported.
    EXPECT_EQ(run.wait_for(std::chrono::milliseconds(500)),
              std::future_status::timeout)
        << "runInitiatorTasks() returned while workers were still running";
    EXPECT_EQ(finished.load(), 0);
    release.set_value();
    EXPECT_EQ(run.get(), -1);
    EXPECT_EQ(finished.load(), kWorkers - 1);
    EXPECT_FALSE(runner.isRunning());
    runner.stopInitiator();
}

TEST(BenchRunnerTest, NonZeroTaskResultFailsTheRun) {
    FakeRunner runner;
    ASSERT_EQ(runner.startInitiator(3), 0);
    EXPECT_EQ(runner.runInitiatorTasks(
                  [](int thread_id) { return thread_id == 2 ? 1 : 0; }),
              -1);
    // Only noteTransferFailed() aborts the run; the next run is unaffected.
    EXPECT_TRUE(runner.isRunning());
    EXPECT_EQ(runner.runInitiatorTasks([](int) { return 0; }), 0);
    runner.stopInitiator();
}

TEST(BenchRunnerTest, TransfersStopAfterAFailure) {
    FakeRunner runner;
    ASSERT_EQ(runner.startInitiator(2), 0);
    std::atomic<int> rejected{0};
    const int rc = runner.runInitiatorTasks([&](int thread_id) {
        if (thread_id == 0) runner.failTransfer();
        // Mimics a benchmark loop: keep issuing until a transfer fails.
        auto transfer = [&] {
            return runner.runSingleTransfer(0, 0, 0, 0, 0, READ, 0, {});
        };
        while (transfer() >= 0) {
            std::this_thread::yield();
        }
        rejected.fetch_add(1);
        return -1;
    });
    EXPECT_EQ(rc, -1);
    EXPECT_EQ(rejected.load(), 2);
    runner.stopInitiator();
}

TEST(BenchRunnerTest, OtherTransfersContinueWhenFailuresAreCounted) {
    FakeRunner runner;
    runner.setStopOnFailure(false);
    ASSERT_EQ(runner.startInitiator(2), 0);
    runner.failTransfer();
    EXPECT_TRUE(runner.isRunning());
    EXPECT_EQ(runner.runInitiatorTasks([&](int) {
        return runner.runSingleTransfer(0, 0, 0, 0, 0, READ, 0, {}) < 0 ? -1
                                                                        : 0;
    }),
              0);
    runner.stopInitiator();
}

TEST(BenchRunnerTest, RestartsWithADifferentThreadCount) {
    FakeRunner runner;
    std::atomic<int> calls{0};
    auto task = [&](int) {
        calls.fetch_add(1);
        return 0;
    };
    ASSERT_EQ(runner.startInitiator(2), 0);
    EXPECT_EQ(runner.runInitiatorTasks(task), 0);
    runner.stopInitiator();
    ASSERT_EQ(runner.startInitiator(5), 0);
    EXPECT_EQ(runner.runInitiatorTasks(task), 0);
    runner.stopInitiator();
    EXPECT_EQ(calls.load(), 7);
}

TEST(BenchRunnerTest, SlotAddressFitsExactlyAndRejectsOnePastTheEnd) {
    constexpr uint64_t kBase = 0x10000, kLength = 4096, kBytes = 1024;
    EXPECT_EQ(FakeRunner::slot(kBase, kLength, kBytes, 0), kBase);
    EXPECT_EQ(FakeRunner::slot(kBase, kLength, kBytes, 3), kBase + 3072);
    // The last slot ends exactly at base + length, which still fits.
    EXPECT_FALSE(FakeRunner::slot(kBase, kLength, kBytes, 4).has_value());
    // One byte shorter and even the last slot no longer fits.
    EXPECT_FALSE(FakeRunner::slot(kBase, kLength - 1, kBytes, 3).has_value());
    // An empty region is always valid and always starts at base.
    EXPECT_EQ(FakeRunner::slot(kBase, 0, 0, 5), kBase);
    EXPECT_EQ(FakeRunner::slot(kBase, kLength, 0, 5), kBase);
}

TEST(BenchRunnerTest, TargetSlotAddressHonorsOffsetAndRangeSize) {
    constexpr uint64_t kBase = 0x20000, kLength = 8192, kBytes = 1024;
    const size_t saved_offset = XferBenchConfig::target_offset;
    const size_t saved_range = XferBenchConfig::target_range_size;
    XferBenchConfig::target_offset = 0;
    XferBenchConfig::target_range_size = 0;
    EXPECT_EQ(FakeRunner::targetSlot(kBase, kLength, kBytes, 6), kBase + 6144);
    // 8 KB / 1 KB = 8 slots, so slot 7 ends exactly at the end of the buffer.
    EXPECT_EQ(FakeRunner::targetSlot(kBase, kLength, kBytes, 7), kBase + 7168);
    EXPECT_FALSE(FakeRunner::targetSlot(kBase, kLength, kBytes, 8).has_value());

    // --target_offset moves the window: slot 0 starts after the offset.
    XferBenchConfig::target_offset = 1024;
    EXPECT_EQ(FakeRunner::targetSlot(kBase, kLength, kBytes, 0), kBase + 1024);
    EXPECT_EQ(FakeRunner::targetSlot(kBase, kLength, kBytes, 6), kBase + 7168);
    EXPECT_FALSE(FakeRunner::targetSlot(kBase, kLength, kBytes, 7).has_value());

    // --target_range_size limits the usable window on its own.
    XferBenchConfig::target_offset = 0;
    XferBenchConfig::target_range_size = 2048;
    EXPECT_TRUE(FakeRunner::targetSlot(kBase, kLength, kBytes, 1).has_value());
    EXPECT_FALSE(FakeRunner::targetSlot(kBase, kLength, kBytes, 2).has_value());

    XferBenchConfig::target_offset = saved_offset;
    XferBenchConfig::target_range_size = saved_range;
}

TEST(BenchRunnerTest, SweepExitStatusNeedsOneSuccessfulPoint) {
    EXPECT_EQ(sweepExitStatus(false, true), EXIT_SUCCESS);
    EXPECT_EQ(sweepExitStatus(false, false), EXIT_FAILURE);
    EXPECT_EQ(sweepExitStatus(true, true), EXIT_FAILURE);
    EXPECT_EQ(sweepExitStatus(true, false), EXIT_FAILURE);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
