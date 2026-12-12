// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
//
// Unit + fake-transport coverage for #5482 / #5481 unregister quiesce:
// - full registered length must see interior WRs; empty length is idle
// - scan reads owned QuiesceSpan, never a freed caller TransferRequest
// - publish and scan share the shard lock; publishing batches are busy
// - mid-submit (settled==0) stays busy even if posted slices already done
// - settled / completed tasks prune and stop blocking unregister
// - waitMemoryIdle returns OK when idle, BatchBusy on timeout, and
//   succeeds once in-flight work settles
// - a non-BatchBusy waitMemoryIdle failure refuses unregister, does not
//   call the transport deregister, and clears releasing
// - concurrent scanners must not report idle while a live span is on wire
// - aligned BatchDesc addresses spread across the 64 live-batch shards
// - submitTransfer + TransferEngineImpl::unregisterLocalMemory e2e via
//   a deterministic fake transport (no RDMA / no fixed sleep)

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include "common/base/status.h"
#include "error.h"
#include "multi_transport.h"
#include "transfer_engine.h"
#include "transfer_engine_impl.h"
#include "transfer_metadata.h"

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

    static void setWaitInject(MultiTransport& mt,
                              Status (*fn)(void*, size_t, int64_t)) {
        mt.wait_idle_inject_ = fn;
    }

    static bool onWire(const Transport::TransferTask& task) {
        return MultiTransport::taskStillOnWire(task);
    }

    static Status admit(MultiTransport& mt,
                        const std::vector<Transport::TransferRequest>& entries,
                        const std::function<Status()>& publish_fn) {
        if (!mt.submit_admission_) return publish_fn();
        return mt.submit_admission_(entries, publish_fn);
    }
};

class TransferEngineImplTestPeer {
   public:
    static void classic(TransferEngine& engine,
                        std::unique_ptr<MultiTransport> multi) {
        engine.use_tent_ = false;
        engine.impl_ = std::make_shared<TransferEngineImpl>(false);
        engine.impl_->multi_transports_ = std::move(multi);
    }

    static TransferEngineImpl& impl(TransferEngine& engine) {
        return *engine.impl_;
    }

    static void wireAdmission(TransferEngineImpl& te) {
        te.multi_transports_->setSubmitAdmission(
            [&te](const std::vector<Transport::TransferRequest>& entries,
                  const std::function<Status()>& publish_fn) {
                return te.withSubmitAdmission(entries, publish_fn);
            });
    }

    static void plantRegion(TransferEngineImpl& te, void* addr,
                            uint64_t length) {
        std::unique_lock<std::shared_mutex> lock(te.mutex_);
        te.local_memory_regions_[reinterpret_cast<uintptr_t>(addr)] =
            TransferEngineImpl::MemoryRegion{
                addr,        length,
                "cpu:0",     /*remote_accessible=*/true,
                /*users=*/0, /*releasing=*/false};
    }

    static int quiesce(TransferEngineImpl& te, void* addr, int64_t timeout_ms) {
        return te.quiesceBeforeDeregister(addr, timeout_ms);
    }

    static int unregisterMemory(TransferEngineImpl& te, void* addr) {
        return te.unregisterLocalMemory(addr, /*update_metadata=*/false);
    }

    static bool releasing(TransferEngineImpl& te, void* addr) {
        std::shared_lock<std::shared_mutex> lock(te.mutex_);
        auto it =
            te.local_memory_regions_.find(reinterpret_cast<uintptr_t>(addr));
        return it != te.local_memory_regions_.end() && it->second.releasing;
    }
};

class MultiTransportBatchTestPeer {
   public:
    static void install(MultiTransport& multi, const std::string& name,
                        std::shared_ptr<Transport> transport) {
        multi.transport_map_[name] = std::move(transport);
    }
};

namespace {

struct BatchDeleter {
    MultiTransport* mt = nullptr;
    void operator()(Transport::BatchDesc* batch) const {
        if (!batch) return;
        if (mt) UnregisterQuiesceTestPeer::untrack(*mt, batch->id);
        delete batch;
    }
};

using BatchPtr = std::unique_ptr<Transport::BatchDesc, BatchDeleter>;

BatchPtr makeBatch(MultiTransport& mt, size_t tasks = 1) {
    auto* batch = new Transport::BatchDesc;
    batch->id = reinterpret_cast<Transport::BatchID>(batch);
    batch->batch_size = tasks;
    batch->task_list.resize(tasks);
    UnregisterQuiesceTestPeer::track(mt, batch->id);
    return BatchPtr(batch, BatchDeleter{&mt});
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

// Holds each task's single slice until release(); models in-flight RDMA.
class QuiesceHoldTransport : public Transport {
   public:
    std::mutex mu;
    std::vector<TransferTask*> held;
    std::function<void()> on_submit;
    // Optional mid-submit watermark: complete first slice, pause, then post
    // a second slice (mirrors RdmaTransport kSubmitWatermark flush).
    bool watermark_pause = false;
    std::promise<void> early_flushed;
    std::shared_future<void> continue_submit;
    std::atomic<bool> complete_{false};

    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest>&) override {
        return Status::NotImplemented("Use MultiTransport");
    }

    Status submitTransferTask(
        const std::vector<TransferTask*>& tasks) override {
        for (auto* task : tasks) {
            if (watermark_pause) {
                __atomic_store_n(&task->slice_count, static_cast<uint64_t>(1),
                                 __ATOMIC_RELEASE);
                __atomic_store_n(&task->success_slice_count,
                                 static_cast<uint64_t>(1), __ATOMIC_RELEASE);
                try {
                    early_flushed.set_value();
                } catch (const std::future_error&) {
                }
                if (continue_submit.valid()) continue_submit.wait();
                __atomic_store_n(&task->slice_count, static_cast<uint64_t>(2),
                                 __ATOMIC_RELEASE);
                {
                    std::lock_guard<std::mutex> lock(mu);
                    held.push_back(task);
                }
            } else {
                __atomic_store_n(&task->slice_count, static_cast<uint64_t>(1),
                                 __ATOMIC_RELEASE);
                {
                    std::lock_guard<std::mutex> lock(mu);
                    held.push_back(task);
                }
            }
        }
        if (on_submit) on_submit();
        return Status::OK();
    }

    void release() {
        std::lock_guard<std::mutex> lock(mu);
        for (auto* task : held) {
            const uint64_t posted =
                __atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE);
            __atomic_store_n(&task->success_slice_count, posted,
                             __ATOMIC_RELEASE);
            __atomic_store_n(&task->failed_slice_count,
                             static_cast<uint64_t>(0), __ATOMIC_RELEASE);
            task->is_finished = true;
        }
        held.clear();
        complete_.store(true, std::memory_order_release);
    }

    Status getTransferStatus(BatchID id, size_t index,
                             TransferStatus& status) override {
        // freeBatchID polls this; mirror a finished WR after release().
        if (complete_.load(std::memory_order_acquire) ||
            (Transport::isValidBatchID(id) &&
             index < Transport::toBatchDesc(id).task_list.size() &&
             Transport::toBatchDesc(id).task_list[index].is_finished)) {
            status.s = TransferStatusEnum::COMPLETED;
        } else {
            status.s = TransferStatusEnum::WAITING;
        }
        status.transferred_bytes = 0;
        return Status::OK();
    }

    const char* getName() const override { return "quiesce-hold-probe"; }
    std::atomic<int> unregister_calls{0};

   private:
    int registerLocalMemory(void*, size_t, const std::string&, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void*, bool) override {
        unregister_calls.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }
    int registerLocalMemoryBatch(const std::vector<BufferEntry>&,
                                 const std::string&) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void*>&) override {
        return 0;
    }
};

class QuiesceE2E : public ::testing::Test {
   protected:
    std::string local = "local:1";
    std::shared_ptr<TransferMetadata> metadata =
        std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    MultiTransport* multi = nullptr;
    std::shared_ptr<QuiesceHoldTransport> transport =
        std::make_shared<QuiesceHoldTransport>();
    TransferEngine engine{false};
    alignas(4096) unsigned char region[4096]{};

    void SetUp() override {
        auto owned = std::make_unique<MultiTransport>(metadata, local);
        multi = owned.get();
        MultiTransportBatchTestPeer::install(*multi, "probe", transport);
        auto segment = std::make_shared<TransferMetadata::SegmentDesc>();
        segment->name = "peer:1";
        segment->protocol = "probe";
        metadata->addLocalSegment(1, segment->name, std::move(segment));
        TransferEngineImplTestPeer::classic(engine, std::move(owned));
        auto& te = TransferEngineImplTestPeer::impl(engine);
        TransferEngineImplTestPeer::wireAdmission(te);
        TransferEngineImplTestPeer::plantRegion(te, region, sizeof(region));
    }

    std::vector<TransferRequest> oneWrite(void* src, size_t len) {
        TransferRequest req{};
        req.opcode = TransferRequest::WRITE;
        req.source = src;
        req.target_id = 1;
        req.target_offset = 0x2000;
        req.length = len;
        return {req};
    }
};

TEST(UnregisterQuiesce, FullRegionSeesInteriorInFlightRange) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 1024, 128, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    // Unregister always passes the registered length (never 0).
    EXPECT_TRUE(UnregisterQuiesceTestPeer::referenced(mt, batch->id, region,
                                                      /*length=*/4096));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
}

TEST(UnregisterQuiesce, MidSubmitStaysBusyEvenIfPostedSlicesCompleted) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 256), 64, 0};
    markPosted(batch.get(), 0, 2);
    markCompleted(batch.get(), 0, /*ok=*/2, /*bad=*/0);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    EXPECT_TRUE(UnregisterQuiesceTestPeer::onWire(batch->task_list[0]));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch.get(), 0);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::onWire(batch->task_list[0]));
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());
}

TEST(UnregisterQuiesce, ScanReadsOwnedSpanAfterCallerRequestIsFreed) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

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
        markPosted(batch.get(), 0, 1);
        UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    }
    batch->task_list[0].request = nullptr;

    EXPECT_TRUE(
        UnregisterQuiesceTestPeer::referenced(mt, batch->id, region, 4096));
}

TEST(UnregisterQuiesce, PublishAndScanShareTheShardLock) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    std::barrier start(3);
    std::atomic<int> publishes{0};

    std::thread writer([&] {
        start.arrive_and_wait();
        for (int i = 0; i < 200; ++i) {
            UnregisterQuiesceTestPeer::begin(mt, batch->id);
            Transport::BatchDesc::QuiesceSpan span{base + 32, 64, 0};
            UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
            publishes.fetch_add(1);
        }
    });
    std::thread reader([&] {
        start.arrive_and_wait();
        for (int i = 0; i < 200; ++i) {
            (void)UnregisterQuiesceTestPeer::busy(mt, region, 4096);
        }
    });
    start.arrive_and_wait();
    writer.join();
    reader.join();

    EXPECT_EQ(publishes.load(), 200);
    markPosted(batch.get(), 0, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
}

TEST(UnregisterQuiesce, AlignedBatchAddressesSpreadAcrossShards) {
    std::set<size_t> buckets;
    std::vector<std::unique_ptr<Transport::BatchDesc>> batches;
    batches.reserve(256);
    for (int i = 0; i < 256; ++i) {
        auto batch = std::make_unique<Transport::BatchDesc>();
        buckets.insert(UnregisterQuiesceTestPeer::shard(
            reinterpret_cast<Transport::BatchID>(batch.get())));
        batches.push_back(std::move(batch));
    }
    EXPECT_GT(buckets.size(), 4u);
}

TEST(UnregisterQuiesce, PublishingBatchIsBusyUntilCommitOrCancel) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::begin(mt, batch->id);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::cancel(mt, batch->id);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::begin(mt, batch->id);
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 8), 16, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
}

TEST(UnregisterQuiesce, SettledSpansArePrunedAndNoLongerBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 16, 32, 0};
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    ASSERT_EQ(batch->quiesce_spans.size(), 1u);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch.get(), 0);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());
}

TEST(UnregisterQuiesce, CompletedSlicesPruneAndClearBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 64), 128, 0};
    markPosted(batch.get(), 0, 2);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    // submitTransferTask returned; mid-submit false-idle no longer applies.
    markSettled(batch.get(), 0);
    markCompleted(batch.get(), 0, /*ok=*/1, /*bad=*/0);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markCompleted(batch.get(), 0, /*ok=*/1, /*bad=*/1);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());
}

TEST(UnregisterQuiesce, PartialOverlapKeepsRegionBusy) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 2048, 64, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 2048 + 1));
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region + 2048, 64));
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 2048));
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region + 2048 + 64, 64));
}

TEST(UnregisterQuiesce, UntrackRemovesBatchFromBusyScan) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{reinterpret_cast<uintptr_t>(region),
                                           64, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
    ASSERT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    UnregisterQuiesceTestPeer::untrack(mt, batch->id);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    // Ownership already released from the live index; prevent double-untrack.
    batch.get_deleter().mt = nullptr;
}

TEST(UnregisterQuiesce, MultiTaskBatchBusyUntilEveryTaskSettles) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt, /*tasks=*/2);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan spans[2] = {
        {base + 16, 32, 0},
        {base + 256, 32, 1},
    };
    UnregisterQuiesceTestPeer::commit(mt, batch->id, spans, 2);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch.get(), 0);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

    markSettled(batch.get(), 1);
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
    EXPECT_TRUE(batch->quiesce_spans.empty());
}

TEST(UnregisterQuiesce, WaitMemoryIdleTimesOutWhileInFlight) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 100), 50, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    const auto st = UnregisterQuiesceTestPeer::waitIdle(mt, region, 4096,
                                                        /*timeout_ms=*/20);
    EXPECT_TRUE(st.IsBatchBusy());
    EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
}

TEST(UnregisterQuiesce, WaitMemoryIdleSucceedsAfterInFlightSettles) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    Transport::BatchDesc::QuiesceSpan span{
        reinterpret_cast<uintptr_t>(region + 100), 50, 0};
    markPosted(batch.get(), 0, 1);
    markSettled(batch.get(), 0);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    std::promise<void> observed_busy;
    std::thread waiter([&] {
        while (!UnregisterQuiesceTestPeer::busy(mt, region, 4096)) {
        }
        observed_busy.set_value();
    });

    ASSERT_EQ(observed_busy.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    std::promise<void> go_complete;
    Status st = Status::OK();
    std::thread idle([&] {
        go_complete.set_value();
        st = UnregisterQuiesceTestPeer::waitIdle(mt, region, 4096,
                                                 /*timeout_ms=*/2000);
    });
    go_complete.get_future().wait();
    // Handshake: waitIdle is running; complete the in-flight slice.
    markCompleted(batch.get(), 0, /*ok=*/1, /*bad=*/0);
    idle.join();
    waiter.join();
    EXPECT_TRUE(st.ok()) << st.ToString();
    EXPECT_FALSE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));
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
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    Transport::BatchDesc::QuiesceSpan span{base + 512, 256, 0};
    markPosted(batch.get(), 0, 1);
    UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);

    constexpr int kReaders = 4;
    constexpr int kIters = 5000;
    std::barrier start(kReaders + 1);
    std::atomic<uint64_t> false_idle{0};
    std::atomic<uint64_t> scans{0};
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&] {
            start.arrive_and_wait();
            for (int i = 0; i < kIters; ++i) {
                if (!UnregisterQuiesceTestPeer::busy(mt, region, 4096)) {
                    false_idle.fetch_add(1, std::memory_order_relaxed);
                }
                scans.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    start.arrive_and_wait();
    for (auto& t : readers) t.join();

    EXPECT_EQ(false_idle.load(), 0u);
    EXPECT_EQ(scans.load(), static_cast<uint64_t>(kReaders * kIters));
}

TEST(UnregisterQuiesce, PublishWindowsAreVisibleToConcurrentScanners) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt);

    alignas(4096) unsigned char region[4096];
    const auto base = reinterpret_cast<uintptr_t>(region);
    std::atomic<uint64_t> generation{0};
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> false_idle{0};
    std::promise<void> readers_ready;
    std::atomic<int> ready_count{0};

    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&] {
            if (ready_count.fetch_add(1) == 3) readers_ready.set_value();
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
    readers_ready.get_future().wait();

    for (int i = 0; i < 150; ++i) {
        UnregisterQuiesceTestPeer::begin(mt, batch->id);
        generation.store(static_cast<uint64_t>(i) * 2 + 1,
                         std::memory_order_release);
        // Handshake: at least one scanner sample of this odd generation.
        for (;;) {
            const uint64_t g = generation.load(std::memory_order_acquire);
            if ((g & 1ULL) == 0) break;
            if (UnregisterQuiesceTestPeer::busy(mt, region, 4096)) break;
        }
        EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

        Transport::BatchDesc::QuiesceSpan span{base + 64, 128, 0};
        markPosted(batch.get(), 0, 1);
        UnregisterQuiesceTestPeer::commit(mt, batch->id, &span, 1);
        EXPECT_TRUE(UnregisterQuiesceTestPeer::busy(mt, region, 4096));

        generation.store(static_cast<uint64_t>(i) * 2 + 2,
                         std::memory_order_release);
        markCompleted(batch.get(), 0, /*ok=*/1, /*bad=*/0);
        (void)UnregisterQuiesceTestPeer::busy(mt, region, 4096);
        markPosted(batch.get(), 0, 0);
        markCompleted(batch.get(), 0, 0, 0);
        __atomic_store_n(&batch->task_list[0].quiesce_settled,
                         static_cast<uint64_t>(0), __ATOMIC_RELEASE);
    }

    stop.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    EXPECT_EQ(false_idle.load(), 0u);
}

TEST(UnregisterQuiesce, SubmitAdmissionBlocksDuringDrain) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    std::atomic<bool> draining{false};
    std::atomic<int> published{0};

    mt.setSubmitAdmission(
        [&](const std::vector<Transport::TransferRequest>&,
            const std::function<Status()>& publish_fn) -> Status {
            if (draining.load()) return Status::BatchBusy("region draining");
            return publish_fn();
        });

    alignas(64) unsigned char region[256];
    Transport::TransferRequest req{};
    req.source = region;
    req.length = 64;
    std::vector<Transport::TransferRequest> entries{req};

    ASSERT_TRUE(UnregisterQuiesceTestPeer::admit(mt, entries, [&] {
                    published.fetch_add(1);
                    return Status::OK();
                }).ok());
    EXPECT_EQ(published.load(), 1);

    draining.store(true);
    EXPECT_TRUE(UnregisterQuiesceTestPeer::admit(mt, entries, [&] {
                    published.fetch_add(1);
                    return Status::OK();
                }).IsBatchBusy());
    EXPECT_EQ(published.load(), 1);
}

TEST(UnregisterQuiesce, SettleHelperMarksTasksOffWire) {
    std::string name = "unregister-quiesce";
    MultiTransport mt(nullptr, name);
    auto batch = makeBatch(mt, /*tasks=*/2);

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
}

TEST_F(QuiesceE2E, SubmitTransferBlocksUnregisterUntilReleased) {
    auto& te = TransferEngineImplTestPeer::impl(engine);
    auto entries = oneWrite(region + 128, 64);
    BatchID batch_id = multi->allocateBatchID(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(ERR_MEMORY));

    std::promise<void> submitted;
    transport->on_submit = [&] { submitted.set_value(); };

    Status submit_st = Status::OK();
    std::thread submitter(
        [&] { submit_st = multi->submitTransfer(batch_id, entries); });
    ASSERT_EQ(submitted.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    submitter.join();
    ASSERT_TRUE(submit_st.ok()) << submit_st.ToString();

    // Short budget: still in flight → ERR_BATCH_BUSY (releasing cleared).
    EXPECT_EQ(
        TransferEngineImplTestPeer::quiesce(te, region, /*timeout_ms=*/30),
        ERR_BATCH_BUSY);

    transport->release();
    EXPECT_EQ(TransferEngineImplTestPeer::unregisterMemory(te, region), 0);
    EXPECT_TRUE(multi->freeBatchID(batch_id).ok());
}

TEST_F(QuiesceE2E, MidSubmitWatermarkFlushStillBlocksUnregister) {
    auto& te = TransferEngineImplTestPeer::impl(engine);
    transport->watermark_pause = true;
    std::promise<void> continue_promise;
    transport->continue_submit = continue_promise.get_future().share();
    auto early = transport->early_flushed.get_future();

    auto entries = oneWrite(region + 64, 32);
    BatchID batch_id = multi->allocateBatchID(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(ERR_MEMORY));

    Status submit_st = Status::OK();
    std::thread submitter(
        [&] { submit_st = multi->submitTransfer(batch_id, entries); });
    ASSERT_EQ(early.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    // Early watermark slices completed, but submitTransferTask has not
    // returned — quiesce_settled is still 0, so unregister must block.
    EXPECT_TRUE(
        UnregisterQuiesceTestPeer::busy(*multi, region, sizeof(region)));
    EXPECT_EQ(
        TransferEngineImplTestPeer::quiesce(te, region, /*timeout_ms=*/30),
        ERR_BATCH_BUSY);

    continue_promise.set_value();
    submitter.join();
    ASSERT_TRUE(submit_st.ok()) << submit_st.ToString();

    transport->release();
    EXPECT_EQ(TransferEngineImplTestPeer::unregisterMemory(te, region), 0);
    EXPECT_TRUE(multi->freeBatchID(batch_id).ok());
}

TEST_F(QuiesceE2E, DrainingRegionRefusesConcurrentSubmit) {
    auto& te = TransferEngineImplTestPeer::impl(engine);
    auto entries = oneWrite(region + 16, 16);
    BatchID batch_id = multi->allocateBatchID(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(ERR_MEMORY));

    std::promise<void> submitted;
    transport->on_submit = [&] { submitted.set_value(); };
    ASSERT_TRUE(multi->submitTransfer(batch_id, entries).ok());
    ASSERT_EQ(submitted.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    // Long drain holds releasing until the held transfer is released.
    std::atomic<int> drain_rc{1};
    std::thread drainer([&] {
        drain_rc = TransferEngineImplTestPeer::quiesce(te, region,
                                                       /*timeout_ms=*/5000);
    });
    const auto releasing_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!TransferEngineImplTestPeer::releasing(te, region)) {
        ASSERT_LT(std::chrono::steady_clock::now(), releasing_deadline)
            << "quiesce did not set releasing";
        std::this_thread::yield();
    }

    BatchID batch2 = multi->allocateBatchID(1);
    auto refused = multi->submitTransfer(batch2, oneWrite(region + 32, 16));
    EXPECT_TRUE(refused.IsBatchBusy()) << refused.ToString();
    EXPECT_TRUE(multi->freeBatchID(batch2).ok());

    transport->release();
    drainer.join();
    EXPECT_EQ(drain_rc.load(), 0);
    EXPECT_EQ(TransferEngineImplTestPeer::unregisterMemory(te, region), 0);
    EXPECT_TRUE(multi->freeBatchID(batch_id).ok());
}

TEST_F(QuiesceE2E, NonBatchBusyWaitRefusesUnregisterAndClearsReleasing) {
    // Old bug: any non-BatchBusy Status fell through to return 0, so
    // unregisterLocalMemory treated a transport error as idle and deregistered.
    UnregisterQuiesceTestPeer::setWaitInject(
        *multi, [](void*, size_t, int64_t) {
            return Status::InvalidArgument("injected waitMemoryIdle failure");
        });
    auto& te = TransferEngineImplTestPeer::impl(engine);
    EXPECT_EQ(TransferEngineImplTestPeer::unregisterMemory(te, region),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(transport->unregister_calls.load(), 0);
    EXPECT_FALSE(TransferEngineImplTestPeer::releasing(te, region));

    // releasing must not stick, so a later submit is still admitted.
    BatchID batch_id = multi->allocateBatchID(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(ERR_MEMORY));
    Status submit_st =
        multi->submitTransfer(batch_id, oneWrite(region + 32, 16));
    EXPECT_TRUE(submit_st.ok()) << submit_st.ToString();
    transport->release();
    EXPECT_TRUE(multi->freeBatchID(batch_id).ok());

    UnregisterQuiesceTestPeer::setWaitInject(*multi, nullptr);
    EXPECT_EQ(TransferEngineImplTestPeer::unregisterMemory(te, region), 0);
    EXPECT_EQ(transport->unregister_calls.load(), 1);
}

}  // namespace
}  // namespace mooncake
