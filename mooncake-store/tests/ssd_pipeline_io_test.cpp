// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#include "ssd_pipeline_io.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <future>
#include <string>
#include <thread>

namespace mooncake::ssd_offload {
namespace {
using namespace std::chrono_literals;

struct Gate {
    std::promise<void> entered, release;
    std::shared_future<void> released = release.get_future().share();
    std::atomic<bool> signalled{false};
    void Wait() {
        if (!signalled.exchange(true)) entered.set_value();
        released.wait();
    }
};

TEST(SsdExecutor, RejectsInvalidLimits) {
    BoundedExecutor zero_workers(0, 1);
    EXPECT_FALSE(zero_workers.valid());
    EXPECT_FALSE(zero_workers.WaitSubmit([] {}));

    BoundedExecutor zero_limit(1, 0);
    EXPECT_FALSE(zero_limit.valid());
    EXPECT_FALSE(zero_limit.WaitSubmit([] {}));

    BoundedExecutor valid_exec(1, 1);
    EXPECT_TRUE(valid_exec.valid());
    ThreadedPipelineDriver invalid_driver({}, {}, nullptr, valid_exec, 0);
    std::array<std::byte, 16> buf{};
    ReadChunk dummy_chunk{0, 16, 0, 16, {}};
    EXPECT_FALSE(
        invalid_driver.SubmitRead({0, 0, 1}, dummy_chunk, {buf.data(), 16}));
    EXPECT_FALSE(
        invalid_driver.SubmitWrite({0, 0, 1}, dummy_chunk, {buf.data(), 16}));
}

TEST(SsdExecutor, WaitSubmitAppliesBackpressureAndDrainsShutdown) {
    BoundedExecutor executor(1, 1);
    Gate gate;
    auto entered = gate.entered.get_future();
    ASSERT_TRUE(executor.WaitSubmit([&] { gate.Wait(); }));
    ASSERT_EQ(entered.wait_for(10s), std::future_status::ready);

    std::promise<void> attempted;
    auto attempting = attempted.get_future();
    std::atomic<bool> finished{false};
    auto waiting = std::async(std::launch::async, [&] {
        attempted.set_value();
        return executor.WaitSubmit([&] { finished.store(true); });
    });
    attempting.wait();
    EXPECT_EQ(waiting.wait_for(20ms), std::future_status::timeout);
    gate.release.set_value();
    EXPECT_TRUE(waiting.get());
    executor.Shutdown();
    EXPECT_TRUE(finished.load());
    EXPECT_FALSE(executor.WaitSubmit([] {}));
}

class MemorySource final : public ReadSource {
   public:
    explicit MemorySource(size_t size) : bytes(size) {
        for (size_t i = 0; i < size; ++i) bytes[i] = std::byte(i % 251);
    }
    uint64_t file_bytes() const noexcept override { return bytes.size(); }
    ReadResult ReadAt(std::span<std::byte> buffer,
                      uint64_t offset) noexcept override {
        ++reads;
        if (gate) gate->Wait();
        if (offset > bytes.size()) return {0, Error::kIoError};
        const size_t count =
            std::min<size_t>(buffer.size(), bytes.size() - offset);
        std::memcpy(buffer.data(), bytes.data() + offset, count);
        return {count, Error::kOk};
    }
    std::vector<std::byte> bytes;
    std::atomic<size_t> reads{0};
    Gate* gate{nullptr};
};

class CopyTarget final : public WriteTarget {
   public:
    explicit CopyTarget(size_t bytes) : bytes(bytes) {}
    Error Write(const ReadChunk& chunk, SlotBuffer buffer) noexcept override {
        ++writes;
        for (const auto& fragment : chunk.fragments) {
            const auto& target = fragment.destination;
            if (target.destination_index != 0 || target.offset > bytes.size() ||
                target.length > bytes.size() - target.offset)
                return Error::kTransferError;
            std::memcpy(bytes.data() + target.offset,
                        buffer.data + fragment.buffer_offset, target.length);
        }
        return Error::kOk;
    }
    std::vector<std::byte> bytes;
    std::atomic<size_t> writes{0};
};

struct Arena {
    alignas(4096) std::array<std::byte, 4096> a{}, b{};
    std::vector<SlotBuffer> buffers() {
        return {{a.data(), a.size()}, {b.data(), b.size()}};
    }
};

ReadPlan Plan(size_t bytes) {
    return BuildReadPlan({bytes, 0, 0, {{0, 0, bytes}}}, {4096, 1, 64}).plan;
}

TEST(SsdPipelineIo, CopiesThroughRealWorkerCompletions) {
    auto source = std::make_shared<MemorySource>(12000);
    auto target = std::make_shared<CopyTarget>(12000);
    BoundedExecutor reads(2, 8);
    Arena arena;
    auto plan = Plan(12000);
    std::vector<size_t> chunk_sources(plan.chunks.size(), 0);
    std::unique_ptr<ReadPipeline> pipeline;
    auto driver = std::make_unique<ThreadedPipelineDriver>(
        std::vector<std::shared_ptr<ReadSource>>{source},
        std::move(chunk_sources), target, reads, 2);
    pipeline = std::make_unique<ReadPipeline>(std::move(plan), arena.buffers(),
                                              *driver);
    ASSERT_EQ(pipeline->Start(), Error::kOk);
    for (size_t count = 0; count < 6 && pipeline->inflight(); ++count) {
        IoCompletion event;
        ASSERT_TRUE(driver->WaitForEvent(event, 10s));
        if (event.stage == SlotStage::kReading) {
            EXPECT_EQ(
                pipeline->ReadDrained(event.token, event.bytes, event.result),
                Error::kOk);
        } else {
            EXPECT_EQ(pipeline->WriteDrained(event.token, event.result),
                      Error::kOk);
        }
    }
    EXPECT_EQ(pipeline->state(), PipelineState::kSucceeded);
    EXPECT_EQ(target->bytes, source->bytes);
    EXPECT_EQ(source->reads.load(), 3u);
    EXPECT_EQ(target->writes.load(), 3u);
}

TEST(SsdPipelineIo, ReadyEventCannotBeOverwrittenBeforeConsumption) {
    auto source = std::make_shared<MemorySource>(4096);
    auto target = std::make_shared<CopyTarget>(4096);
    BoundedExecutor reads(1, 4);
    Arena arena;
    auto chunk = Plan(4096).chunks[0];
    ThreadedPipelineDriver driver({source}, {0}, target, reads, 1);
    SlotToken token{0, 1, 0};
    ASSERT_TRUE(driver.SubmitRead(token, chunk, arena.buffers()[0]));
    // Drain the single-worker read executor with a barrier task so the first
    // task is guaranteed to have transitioned the slot record to State::kReady
    // before testing that a duplicate SubmitRead is rejected.
    std::promise<void> barrier;
    ASSERT_TRUE(reads.WaitSubmit([&] { barrier.set_value(); }));
    ASSERT_EQ(barrier.get_future().wait_for(10s), std::future_status::ready);
    auto next = token;
    ++next.generation;
    EXPECT_FALSE(driver.SubmitRead(next, chunk, arena.buffers()[0]));
    IoCompletion event;
    ASSERT_TRUE(driver.WaitForEvent(event, 10s));
    EXPECT_EQ(event.token.generation, 1u);
    EXPECT_EQ(event.bytes, 4096u);
    ASSERT_TRUE(driver.SubmitRead(next, chunk, arena.buffers()[0]));
    ASSERT_TRUE(driver.WaitForEvent(event, 10s));
    EXPECT_EQ(event.token.generation, 2u);
}

TEST(SsdPipelineIo, DestructorWaitsForRunningReadAndPinsSource) {
    Gate gate;
    auto entered = gate.entered.get_future();
    auto source = std::make_shared<MemorySource>(4096);
    source->gate = &gate;
    std::weak_ptr<ReadSource> weak_source = source;
    auto target = std::make_shared<CopyTarget>(4096);
    BoundedExecutor reads(1, 4);
    Arena arena;
    auto chunk = Plan(4096).chunks[0];
    auto driver = std::make_unique<ThreadedPipelineDriver>(
        std::vector<std::shared_ptr<ReadSource>>{source},
        std::vector<size_t>{0}, target, reads, 1);
    EXPECT_TRUE(driver->SubmitRead({0, 1, 0}, chunk, arena.buffers()[0]));
    ASSERT_EQ(entered.wait_for(10s), std::future_status::ready);
    source.reset();
    auto closing =
        std::async(std::launch::async,
                   [driver = std::move(driver)]() mutable { driver.reset(); });
    EXPECT_EQ(closing.wait_for(20ms), std::future_status::timeout);
    EXPECT_FALSE(weak_source.expired());
    gate.release.set_value();
    closing.get();
    EXPECT_TRUE(weak_source.expired());
}

TEST(SsdExecutor, ShutdownWakesBlockedWaitSubmitWaiter) {
    BoundedExecutor executor(1, 1);
    Gate gate;
    auto entered = gate.entered.get_future();
    ASSERT_TRUE(executor.WaitSubmit([&] { gate.Wait(); }));
    ASSERT_EQ(entered.wait_for(10s), std::future_status::ready);

    // With max_outstanding=1, the in-flight task already occupies `pending==1`,
    // so the next WaitSubmit blocks on `pending < limit` until Shutdown sets
    // `stopping = true` and wakes it to return false.
    std::promise<void> about_to_block;
    auto ready = about_to_block.get_future();
    auto blocked = std::async(std::launch::async, [&] {
        about_to_block.set_value();
        return executor.WaitSubmit([] {});
    });
    ASSERT_EQ(ready.wait_for(10s), std::future_status::ready);
    EXPECT_EQ(blocked.wait_for(20ms), std::future_status::timeout);

    std::thread unblocker([&] {
        (void)blocked.wait_for(10s);
        gate.release.set_value();
    });
    executor.Shutdown();
    unblocker.join();
    EXPECT_FALSE(blocked.get());
}

TEST(SsdPipelineIo, PropagatesReadErrnoWriteErrorAndMultiSourceRouting) {
    class FailingReadSource final : public ReadSource {
       public:
        uint64_t file_bytes() const noexcept override { return 8192; }
        ReadResult ReadAt(std::span<std::byte>, uint64_t) noexcept override {
            return {0, Error::kIoError, EIO};
        }
    };

    auto good_source = std::make_shared<MemorySource>(4096);
    auto bad_source = std::make_shared<FailingReadSource>();
    auto target = std::make_shared<CopyTarget>(8192);
    BoundedExecutor reads(2, 8);
    Arena arena;

    auto p0 = BuildReadPlan({4096, 0, 0, {{0, 0, 4096}}}, {4096, 1, 8}).plan;
    auto p1 = BuildReadPlan({4096, 0, 0, {{0, 4096, 4096}}}, {4096, 1, 8}).plan;
    ReadPlan combined;
    combined.slot_bytes = 4096;
    combined.alignment = 1;
    combined.payload_bytes = 8192;
    combined.io_bytes = 8192;
    combined.chunks.push_back(p0.chunks[0]);
    combined.chunks.push_back(p1.chunks[0]);

    std::unique_ptr<ReadPipeline> pipeline;
    auto driver = std::make_unique<ThreadedPipelineDriver>(
        std::vector<std::shared_ptr<ReadSource>>{good_source, bad_source},
        std::vector<size_t>{0, 1}, target, reads, 2);
    pipeline = std::make_unique<ReadPipeline>(std::move(combined),
                                              arena.buffers(), *driver);
    ASSERT_EQ(pipeline->Start(), Error::kOk);

    bool saw_eio = false;
    while (pipeline->inflight()) {
        IoCompletion event;
        ASSERT_TRUE(driver->WaitForEvent(event, 10s));
        if (event.stage == SlotStage::kReading) {
            if (event.result == Error::kIoError && event.sys_errno == EIO) {
                saw_eio = true;
            }
            (void)pipeline->ReadDrained(event.token, event.bytes, event.result);
        } else {
            (void)pipeline->WriteDrained(event.token, event.result);
        }
    }
    EXPECT_TRUE(saw_eio);
    EXPECT_EQ(pipeline->state(), PipelineState::kFailed);

    // Also verify WriteTarget failure propagates cleanly in inline-write mode.
    auto bad_target =
        std::make_shared<CopyTarget>(1024);  // too small -> kTransferError
    auto single_plan = Plan(4096);
    std::unique_ptr<ReadPipeline> write_fail_pipeline;
    auto write_fail_driver = std::make_unique<ThreadedPipelineDriver>(
        std::vector<std::shared_ptr<ReadSource>>{good_source},
        std::vector<size_t>{0}, bad_target, reads, 1);
    write_fail_pipeline = std::make_unique<ReadPipeline>(
        std::move(single_plan), std::vector<SlotBuffer>{arena.buffers()[0]},
        *write_fail_driver);
    ASSERT_EQ(write_fail_pipeline->Start(), Error::kOk);
    while (write_fail_pipeline->inflight()) {
        IoCompletion event;
        ASSERT_TRUE(write_fail_driver->WaitForEvent(event, 10s));
        if (event.stage == SlotStage::kReading) {
            EXPECT_EQ(write_fail_pipeline->ReadDrained(event.token, event.bytes,
                                                       event.result),
                      Error::kOk);
        } else {
            EXPECT_EQ(event.result, Error::kTransferError);
            EXPECT_EQ(
                write_fail_pipeline->WriteDrained(event.token, event.result),
                Error::kOk);
        }
    }
    EXPECT_EQ(write_fail_pipeline->state(), PipelineState::kFailed);
    EXPECT_EQ(write_fail_pipeline->error(), Error::kTransferError);
}

TEST(SsdPipelineIo, MidReadFileTruncationDrainsSlotsAndSurfacesShortRead) {
    struct ScopedTempFile {
        int fd{-1};
        std::string path;
        ScopedTempFile() {
            path = (std::filesystem::temp_directory_path() /
                    "mooncake-ssd-midtrunc-XXXXXX")
                       .string();
            fd = mkstemp(path.data());
        }
        ~ScopedTempFile() {
            if (fd >= 0) close(fd);
            if (!path.empty()) unlink(path.c_str());
        }
    } temp;
    ASSERT_GE(temp.fd, 0);

    std::vector<std::byte> payload(32768);
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = std::byte((i * 31 + 7) % 251);
    }
    ASSERT_EQ(write(temp.fd, payload.data(), payload.size()),
              static_cast<ssize_t>(payload.size()));

    // OpenPosixReadSource validates st_size >= min_file_bytes at open time,
    // then ftruncate shrinks the backing file to 6000 bytes so chunk #0
    // (0..4096) completes cleanly while chunk #1 (4096..8192) hits a real
    // 1904-byte pread short read in flight.
    auto opened = OpenPosixReadSource(temp.path, payload.size());
    ASSERT_EQ(opened.error, Error::kOk);
    ASSERT_NE(opened.source, nullptr);
    ASSERT_EQ(ftruncate(temp.fd, 6000), 0);

    auto target = std::make_shared<CopyTarget>(payload.size());
    BoundedExecutor reads(2, 8);
    Arena arena;
    auto plan = Plan(payload.size());
    ASSERT_EQ(plan.chunks.size(), 8u);
    std::vector<size_t> chunk_sources(plan.chunks.size(), 0);
    std::unique_ptr<ReadPipeline> pipeline;
    auto driver = std::make_unique<ThreadedPipelineDriver>(
        std::vector<std::shared_ptr<ReadSource>>{opened.source},
        std::move(chunk_sources), target, reads, 2);
    pipeline = std::make_unique<ReadPipeline>(std::move(plan), arena.buffers(),
                                              *driver);
    ASSERT_EQ(pipeline->Start(), Error::kOk);

    while (pipeline->inflight()) {
        IoCompletion event;
        ASSERT_TRUE(driver->WaitForEvent(event, 10s));
        if (event.stage == SlotStage::kReading) {
            EXPECT_EQ(
                pipeline->ReadDrained(event.token, event.bytes, event.result),
                Error::kOk);
        } else {
            EXPECT_EQ(pipeline->WriteDrained(event.token, event.result),
                      Error::kOk);
        }
    }
    EXPECT_EQ(pipeline->state(), PipelineState::kFailed);
    EXPECT_EQ(pipeline->error(), Error::kIoError);
}

}  // namespace
}  // namespace mooncake::ssd_offload
