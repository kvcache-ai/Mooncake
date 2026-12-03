// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
//
// Unit coverage for #5482 / #5481 unregister quiesce:
// - full registered length must see interior WRs; empty length is idle
// - scan reads owned QuiesceSpan, never a freed caller TransferRequest
// - publish and scan share the shard lock; publishing batches are busy
// - mid-submit (settled==0) stays busy even if posted slices already done
// - settled / completed tasks prune and stop blocking unregister
// - waitMemoryIdle returns OK when idle, BatchBusy on timeout, and
//   succeeds once in-flight work settles
// - concurrent scanners must not report idle while a live span is on wire
// - aligned BatchDesc addresses spread across the 64 live-batch shards

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <set>
#include <thread>
#include <vector>

#include "common/base/status.h"
#include "multi_transport.h"

namespace mooncake {

class UnregisterQuiesceTestPeer {
   public:
    static size_t shard(Transport::BatchID batch_id) {
        return MultiTransport::liveBatchShard(batch_id);
    }

    static void track(MultiTransport& mt, Transport::BatchID batch_id) {
        mt.trackLiveBatch(batch_id);
    }

    static void untrack(MultiTransport& mt, Transport::BatchID batch_id) {
        mt.untrackLiveBatch(batch_id);
    }

    static void begin(MultiTransport& mt, Transport::BatchID batch_id) {
        mt.beginQuiescePublish(batch_id);
    }

    static void commit(MultiTransport& mt, Transport::BatchID batch_id,
                       const Transport::BatchDesc::QuiesceSpan* spans,
                       size_t count) {
        mt.commitQuiesceSpans(batch_id, spans, count);
    }

    static void cancel(MultiTransport& mt, Transport::BatchID batch_id) {
        mt.cancelQuiescePublish(batch_id);
    }

    static void settle(MultiTransport& mt, Transport::BatchID batch_id,
                       size_t task_base) {
        mt.settleQuiesceTasks(batch_id, task_base);
    }

    static bool referenced(MultiTransport& mt, Transport::BatchID batch_id,
                           void* addr, size_t length) {
        return mt.memoryReferencedByBatch(batch_id, addr, length,
                                          /*prune=*/true);
    }

    static bool busy(MultiTransport& mt, void* addr, size_t length) {
        return mt.memoryBusy(addr, length);
    }

    static Status waitIdle(MultiTransport& mt, void* addr, size_t length,
                           int64_t timeout_ms) {
        return mt.waitMemoryIdle(addr, length, timeout_ms);
    }

    static bool onWire(const Transport::TransferTask& task) {
        return MultiTransport::taskStillOnWire(task);
    }

    static Status pin(MultiTransport& mt,
                      const std::vector<Transport::TransferRequest>& entries,
                      std::vector<uintptr_t>* pinned_bases) {
        if (!mt.submit_pin_) return Status::OK();
        return mt.submit_pin_(entries, pinned_bases);
    }

    static void unpin(MultiTransport& mt,
                      const std::vector<uintptr_t>& pinned_bases) {
        if (mt.submit_unpin_) mt.submit_unpin_(pinned_bases);
    }
};

namespace {

Transport::BatchDesc* newBatch(size_t tasks = 1) {
    auto* batch = new Transport::BatchDesc;
    batch->id = reinterpret_cast<Transport::BatchID>(batch);
    batch->batch_size = tasks;
    batch->task_list.resize(tasks);
    return batch;
}

void markPosted(Transport::BatchDesc* batch, size_t task_index,
                uint64_t slices) {
    __atomic_store_n(&batch->task_list[task_index].slice_count, slices,
                     __ATOMIC_RELEASE);
}

void markCompleted(Transport::BatchDesc* batch, size_t task_index, uint64_t ok,
                   uint64_t bad = 0) {
    __atomic_store_n(&batch->task_list[task_index].success_slice_count, ok,
                     __ATOMIC_RELEASE);
    __atomic_store_n(&batch->task_list[task_index].failed_slice_count, bad,
                     __ATOMIC_RELEASE);
}

void markSettled(Transport::BatchDesc* batch, size_t task_index = 0) {
    __atomic_store_n(&batch->task_list[task_index].quiesce_settled,
                     static_cast<uint64_t>(1), __ATOMIC_RELEASE);
}

void destroyBatch(MultiTransport& mt, Transport::BatchDesc* batch) {
    UnregisterQuiesceTestPeer::untrack(mt, batch->id);
    delete batch;
}

TEST(UnregisterQuiesce, FullRegionSeesInteriorInFlightRange) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 1024, 128, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    // Empty length is an empty interval and must not block unregister.
    EXPECT_FALSE(UnregisterQuiesceTestPeer::referenced(mt, batch->id, region,
                                                       /*length=*/0));
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, /*length=*/0));
    // Full registered length (unregister path) must see the interior WR.
    EXPECT_TRUE(UnregisterQuiesceTestPeer::referenced(mt, batch->id, region,
                                                      /*length=*/4096));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, MidSubmitStaysBusyEvenIfPostedSlicesCompleted) {
    // RdmaTransport can flush a watermark of slices and complete them while
    // submitTransferTask is still posting. Until quiesce_settled is set,
    // the span must stay on-wire.
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 256), 64, 0};
    markPosted(batch, 0, 2);
    markCompleted(batch, 0, /*ok=*/2, /*bad=*/0);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    EXPECT_TRUE(UnregisterQuiesceTestPeer::onWire(batch->task_list[0]));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch, 0);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::onWire(batch->task_list[0]));
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, ScanReadsOwnedSpanAfterCallerRequestIsFreed) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{};
    {
        auto requests =
            std::make_unique<std::vector<Transport::TransferRequest>>(1);
        (*requests)[0].source = region + 64;
        (*requests)[0].length = 32;
        span.addr = reinterpret_cast<uintptr_t>((*requests)[0].source);
        span.length = (*requests)[0].length;
        span.task_index = 0;
        batch->task_list[0].request = &(*requests)[0];
        markPosted(batch, 0, 1);
        UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    }
    batch->task_list[0].request = nullptr;

    EXPECT_TRUE(
        UnregisterQuiesceTestPeer::referenced(mt, batch->id, region, 4096));
    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, PublishAndScanShareTheShardLock) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    std::atomic<bool> start{false};
    std::atomic<int> publishes{0};

    std::thread writer([&] {
        while (!start.load()) {
        }
        for (int i = 0; i < 200; ++i) {
            UnregisterQuiesceTestPeer::begin(mt, batch->id);
            Transport::BatchDesc::QuiesceSpan span{base + 32, 64, 0};
            UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
            publishes.fetch_add(1);
        }
    });
    std::thread reader([&] {
        while (!start.load()) {
        }
        for (int i = 0; i < 200; ++i) {
            (void)UnregisterQuiesceTestPeer::busy(mt, region, 4096);
        }
    });
    start.store(true);
    writer.join();
    reader.join();

    EXPECT_EQ(publishes.load(), 200);
    markPosted(batch, 0, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, AlignedBatchAddressesSpreadAcrossShards) {
    std::set<size_t> buckets;
    std::vector<Transport::BatchDesc*> batches;
    batches.reserve(256);
    for (int i = 0; i < 256; ++i) {
        auto* batch = new Transport::BatchDesc;
        batches.push_back(batch);
        buckets.insert(UnregisterQuiesceTestPeer::shard(
            reinterpret_cast<Transport::BatchID>(batch)));
    }
    for (auto* batch : batches) delete batch;
    EXPECT_GT(buckets.size(), 4u);
}

TEST(UnregisterQuiesce, PublishingBatchIsBusyUntilCommitOrCancel) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::begin(mt, batch->id);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::cancel(mt, batch->id);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::begin(mt, batch->id);
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 8), 16, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, SettledSpansArePrunedAndNoLongerBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 16, 32, 0};
    // Submit returned with no slices posted: settled and idle.
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    ASSERT_EQ(batch->quiesce_spans.size(), 1u);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch, 0);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, CompletedSlicesPruneAndClearBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 64), 128, 0};
    markPosted(batch, 0, 2);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    // One of two slices done: still on the wire.
    markCompleted(batch, 0, /*ok=*/1, /*bad=*/0);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markCompleted(batch, 0, /*ok=*/1, /*bad=*/1);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, PartialOverlapKeepsRegionBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    // Span occupies [2048, 2048+64). Unregister left half overlaps it.
    Transport::BatchDesc::QuiesceSpan span{base + 2048, 64, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 2048 + 1));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region + 2048, 64));
    // Adjacent, non-overlapping left side is idle.
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 2048));
    // Adjacent right side is idle.
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region + 2048 + 64, 64));

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, UntrackRemovesBatchFromBusyScan) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{reinterpret_cast<uintptr_t>(region),
                                           64, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    ASSERT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::untrack(mt, batch->id);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    delete batch;
}

TEST(UnregisterQuiesce, MultiTaskBatchBusyUntilEveryTaskSettles) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch(/*tasks=*/2);
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan spans[2] = {
        {base + 16, 32, 0},
        {base + 256, 32, 1},
    };
    UnregisterQuiesceTestPeer::commit(mt, batch->id, spans, 2);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch, 0);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch, 1);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, WaitMemoryIdleTimesOutWhileInFlight) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 100), 50, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    const auto st = UnregisterQuiesceTestPeer::waitIdle(mt, region, 4096,
                                                        /*timeout_ms=*/20);
    EXPECT_TRUE(st.IsBatchBusy());
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, WaitMemoryIdleSucceedsAfterInFlightSettles) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 100), 50, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    std::atomic<bool> started{false};
    std::thread settler([&] {
        while (!started.load(std::memory_order_acquire)) {
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        markCompleted(batch, 0, /*ok=*/1, /*bad=*/0);
    });

    started.store(true, std::memory_order_release);
    const auto st = UnregisterQuiesceTestPeer::waitIdle(mt, region, 4096,
                                                        /*timeout_ms=*/2000);
    settler.join();
    EXPECT_TRUE(st.ok());
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, WaitMemoryIdleOkWhenAlreadyIdle) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    alignas(4096) unsigned char region[4096];
    const auto st =
        UnregisterQuiesceTestPeer::waitIdle(mt, region, 4096, /*timeout_ms=*/0);
    EXPECT_TRUE(st.ok());
}

TEST(UnregisterQuiesce, ConcurrentScansNeverMissLivePostedSpan) {
    // After commit with slices still on the wire, shared-lock scanners plus
    // the unique confirm path must never observe idle. This is the Type-2
    // contract: unregister must not race past an in-flight WR.
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 512, 256, 0};
    markPosted(batch, 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    std::atomic<bool> start{false};
    std::atomic<uint64_t> false_idle{0};
    std::atomic<uint64_t> scans{0};
    constexpr int kReaders = 4;
    constexpr int kIters = 5000;
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {
            }
            for (int i = 0; i < kIters; ++i) {
                if (!UnregisterQuiesceTestPeer::busy(mt, region, 4096)) {
                    false_idle.fetch_add(1, std::memory_order_relaxed);
                }
                scans.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();

    EXPECT_EQ(false_idle.load(), 0u);
    EXPECT_EQ(scans.load(), static_cast<uint64_t>(kReaders * kIters));
    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, PublishWindowsAreVisibleToConcurrentScanners) {
    // Odd generation => begin..commit critical section is live.
    // A scanner that samples the same odd generation must observe busy.
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch();
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    std::atomic<uint64_t> generation{0};
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> false_idle{0};

    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&] {
            while (!stop.load(std::memory_order_acquire)) {
                const uint64_t g = generation.load(std::memory_order_acquire);
                if ((g & 1ULL) == 0) continue;
                const bool busy =
                    UnregisterQuiesceTestPeer::busy(mt, region, 4096);
                if (!busy && generation.load(std::memory_order_acquire) == g) {
                    false_idle.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    for (int i = 0; i < 150; ++i) {
        UnregisterQuiesceTestPeer::begin(mt, batch->id);
        generation.store(static_cast<uint64_t>(i) * 2 + 1,
                         std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

        Transport::BatchDesc::QuiesceSpan span{base + 64, 128, 0};
        markPosted(batch, 0, 1);
        UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

        // Close the "must be busy" window before completing the WR so
        // concurrent scanners cannot sample odd+idle.
        generation.store(static_cast<uint64_t>(i) * 2 + 2,
                         std::memory_order_release);
        markCompleted(batch, 0, /*ok=*/1, /*bad=*/0);
        (void)UnregisterQuiesceTestPeer::busy(mt, region, 4096);
        markPosted(batch, 0, 0);
        markCompleted(batch, 0, 0, 0);
        __atomic_store_n(&batch->task_list[0].quiesce_settled,
                         static_cast<uint64_t>(0), __ATOMIC_RELEASE);
    }

    stop.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    EXPECT_EQ(false_idle.load(), 0u);
    destroyBatch(mt, batch);
}

TEST(UnregisterQuiesce, SubmitPinHooksBlockDuringDrain) {
    // Models TransferEngineImpl releasing + submit_pins without a full TE:
    // draining rejects new pins; a held pin keeps unregister from racing
    // ahead of span publish.
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    std::atomic<bool> draining{false};
    std::atomic<int> pins{0};

    mt.setSubmitPinHooks(
        [&](const std::vector<Transport::TransferRequest>& entries,
            std::vector<uintptr_t>* pinned_bases) -> Status {
            if (draining.load()) return Status::BatchBusy("region draining");
            pinned_bases->clear();
            for (const auto& e : entries) {
                pinned_bases->push_back(reinterpret_cast<uintptr_t>(e.source));
                pins.fetch_add(1);
            }
            return Status::OK();
        },
        [&](const std::vector<uintptr_t>& pinned_bases) {
            pins.fetch_sub(static_cast<int>(pinned_bases.size()));
        });

    alignas(64) unsigned char region[256];
    Transport::TransferRequest req{};
    req.source = region;
    req.length = 64;
    std::vector<Transport::TransferRequest> entries{req};
    std::vector<uintptr_t> bases;

    ASSERT_TRUE(UnregisterQuiesceTestPeer::pin(mt, entries, &bases).ok());
    EXPECT_EQ(pins.load(), 1);
    EXPECT_EQ(bases.size(), 1u);

    draining.store(true);
    std::vector<uintptr_t> refused;
    EXPECT_TRUE(
        UnregisterQuiesceTestPeer::pin(mt, entries, &refused).IsBatchBusy());
    EXPECT_EQ(pins.load(), 1);

    UnregisterQuiesceTestPeer::unpin(mt, bases);
    EXPECT_EQ(pins.load(), 0);
}

TEST(UnregisterQuiesce, SettleHelperMarksTasksOffWire) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto* batch = newBatch(/*tasks=*/2);
    UnregisterQuiesceTestPeer::track(mt, batch->id);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan spans[2] = {
        {base, 16, 0},
        {base + 32, 16, 1},
    };
    UnregisterQuiesceTestPeer::commit(mt, batch->id, spans, 2);
    ASSERT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::settle(mt, batch->id, /*task_base=*/0);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());

    destroyBatch(mt, batch);
}

}  // namespace
}  // namespace mooncake
