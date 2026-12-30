#include "ha/oplog/ha_journal.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "test_batch_committer.h"

namespace mooncake::test {
namespace {

class InMemoryHaKvBackend : public HaKvBackend {
   public:
    explicit InMemoryHaKvBackend(bool supports_txn = true)
        : supports_txn_(supports_txn) {}

    void FailNextTxns(ErrorCode error) {
        std::lock_guard lock(mu_);
        forced_txn_error_ = error;
    }

    void BlockWrites(bool fail_first = false) {
        std::lock_guard lock(block_mu_);
        block_writes_ = true;
        fail_first_ = fail_first;
    }

    void ReleaseWrites() {
        std::lock_guard lock(block_mu_);
        block_writes_ = false;
        block_cv_.notify_all();
    }

    bool WaitUntilWriteEntered() {
        std::unique_lock lock(block_mu_);
        return entered_cv_.wait_for(lock, std::chrono::seconds(5),
                                    [this] { return write_entered_; });
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard lock(mu_);
        auto it = kvs_.find(std::string(key));
        if (it == kvs_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard lock(mu_);
        kvs_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard lock(mu_);
        kvs.clear();
        for (auto it = kvs_.lower_bound(std::string(begin_key));
             it != kvs_.end() && it->first < end_key; ++it) {
            kvs.push_back({.key = it->first, .value = it->second});
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        std::lock_guard lock(mu_);
        auto first = kvs_.lower_bound(std::string(begin_key));
        auto last = kvs_.lower_bound(std::string(end_key));
        kvs_.erase(first, last);
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return supports_txn_; }

    ErrorCode Txn(const KvTxn& txn) override {
        {
            std::unique_lock lock(block_mu_);
            if (fail_first_) {
                fail_first_ = false;
                return ErrorCode::ETCD_OPERATION_ERROR;
            }
            if (block_writes_) {
                write_entered_ = true;
                entered_cv_.notify_all();
                block_cv_.wait(lock, [this] { return !block_writes_; });
            }
        }
        std::lock_guard lock(mu_);
        if (forced_txn_error_ != ErrorCode::OK) {
            return forced_txn_error_;
        }
        for (const auto& cmp : txn.compares) {
            auto it = kvs_.find(cmp.key);
            if (cmp.kind == KvCompareKind::kKeyNotExists) {
                if (it != kvs_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (cmp.kind == KvCompareKind::kValueEquals) {
                if (it == kvs_.end() || it->second != cmp.expected_value) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            }
        }
        for (const auto& put : txn.puts) {
            kvs_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

   private:
    bool supports_txn_{true};
    std::mutex mu_;
    std::map<std::string, std::string> kvs_;
    ErrorCode forced_txn_error_{ErrorCode::OK};

    std::mutex block_mu_;
    std::condition_variable block_cv_;
    std::condition_variable entered_cv_;
    bool block_writes_{false};
    bool fail_first_{false};
    bool write_entered_{false};
};

// Ensures blocked backend writes are always released and threads joined even
// if an ASSERT_* exits a test early.
struct BlockedWriteGuard {
    std::shared_ptr<InMemoryHaKvBackend> backend;
    std::thread* thread_to_join{nullptr};

    ~BlockedWriteGuard() {
        if (backend) {
            backend->ReleaseWrites();
        }
        if (thread_to_join && thread_to_join->joinable()) {
            thread_to_join->join();
        }
    }
};

OpLogEntry MakeEntry(OpType type, std::string tenant, std::string key,
                     std::string payload = "val") {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = std::move(tenant);
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    return entry;
}

TEST(HaJournalTest, StandaloneDisabledIsNoOp) {
    HaJournalConfig cfg;
    cfg.enabled = false;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    EXPECT_FALSE(journal.IsEnabled());
    EXPECT_FALSE(journal.IsActive());
    EXPECT_EQ(journal.Initialize(), ErrorCode::OK);
    EXPECT_FALSE(journal.IsActive());

    // Explicit backend injection on a disabled journal must fail closed and
    // preserve the zero-thread standalone invariant.
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    EXPECT_EQ(journal.Initialize(backend), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(journal.IsActive());

    auto fut = journal.AwaitDurable(42);
    ASSERT_TRUE(fut.hasResult());
    EXPECT_EQ(fut.value(), ErrorCode::OK);

    EXPECT_EQ(journal.Reserve().error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        journal.Append(MakeEntry(OpType::PUT_END, "default", "k1")).error(),
        ErrorCode::INVALID_PARAMS);
    journal.RequestStop();
    journal.Stop();
    journal.Stop();
}

TEST(HaJournalTest, EnabledWithoutBackendFailsClosed) {
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    EXPECT_TRUE(journal.IsEnabled());
    EXPECT_FALSE(journal.IsActive());
    EXPECT_EQ(journal.Initialize(), ErrorCode::OK);
    EXPECT_FALSE(journal.IsActive());

    EXPECT_EQ(journal.Reserve().error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(
        journal.Append(MakeEntry(OpType::PUT_END, "default", "k1")).error(),
        ErrorCode::INTERNAL_ERROR);

    auto fut = journal.AwaitDurable(1);
    ASSERT_TRUE(fut.hasResult());
    EXPECT_EQ(fut.value(), ErrorCode::INTERNAL_ERROR);
}

TEST(HaJournalTest, InitializeEnforcesSingleInitTxnAndFencingView) {
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    cfg.view_version = 7;

    HaJournal journal(cfg);
    auto no_txn = std::make_shared<InMemoryHaKvBackend>(false);
    EXPECT_EQ(journal.Initialize(no_txn), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(journal.IsActive());

    auto backend = std::make_shared<InMemoryHaKvBackend>(true);
    EXPECT_EQ(journal.Initialize(backend), ErrorCode::OK);
    EXPECT_TRUE(journal.IsActive());

    // Single-init contract: re-initializing an active journal must fail.
    EXPECT_EQ(journal.Initialize(backend),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    journal.Stop();
}

TEST(HaJournalTest, AppendAndReservationCommitPreserveOrderAndCallbacks) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    cfg.max_entries_per_batch = 16;

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);
    ASSERT_TRUE(journal.IsActive());

    EXPECT_EQ(journal.Reserve(0).error(), ErrorCode::INVALID_PARAMS);

    auto single_durable = std::make_shared<std::promise<OpLogEntry>>();
    auto single_future = single_durable->get_future();
    auto single_seq =
        journal.Append(MakeEntry(OpType::PUT_END, "ignored_tenant", "k1"),
                       [single_durable](const OpLogEntry& entry) {
                           single_durable->set_value(entry);
                       });
    ASSERT_TRUE(single_seq.has_value());
    ASSERT_EQ(single_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    const OpLogEntry cb_entry = single_future.get();
    EXPECT_EQ(cb_entry.sequence_id, single_seq.value());
    EXPECT_EQ(cb_entry.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(cb_entry.object_key, "k1");

    auto resv = journal.Reserve();
    ASSERT_TRUE(resv.has_value());
    auto reserved_seq =
        resv->Commit(MakeEntry(OpType::REMOVE, "default", "k1"));
    ASSERT_TRUE(reserved_seq.has_value());
    EXPECT_GT(reserved_seq.value(), single_seq.value());
    // Consumed reservation rejects reuse.
    EXPECT_EQ(resv->Commit(MakeEntry(OpType::REMOVE, "default", "k1")).error(),
              ErrorCode::INVALID_PARAMS);

    auto batch_resv = journal.Reserve(2);
    ASSERT_TRUE(batch_resv.has_value());
    auto batch_last_seq =
        batch_resv->Commit({MakeEntry(OpType::PUT_END, "default", "k2"),
                            MakeEntry(OpType::PUT_END, "default", "k3")});
    ASSERT_TRUE(batch_last_seq.has_value());
    EXPECT_EQ(batch_last_seq.value(), reserved_seq.value() + 2);

    auto durable_promise = std::make_shared<std::promise<ErrorCode>>();
    auto durable_future = durable_promise->get_future();
    [[maybe_unused]] auto wait_handle =
        journal.AwaitDurable(batch_last_seq.value())
            .thenValue([durable_promise](ErrorCode err) {
                durable_promise->set_value(err);
            });
    ASSERT_EQ(durable_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(durable_future.get(), ErrorCode::OK);

    journal.Stop();
}

TEST(HaJournalTest, ReservationSlotCountMismatchReleasesSlots) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    cfg.max_entries_per_batch = 2;

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);

    // Mixing Reserve(2) with single-entry Commit must fail and release all 2
    // slots rather than leaking open_waiting_slots.
    {
        auto resv = journal.Reserve(2);
        ASSERT_TRUE(resv.has_value());
        EXPECT_EQ(
            resv->Commit(MakeEntry(OpType::PUT_END, "default", "k1")).error(),
            ErrorCode::INVALID_PARAMS);
    }

    // Batch Commit with wrong entry count must also reject and release slots.
    {
        auto resv = journal.Reserve(2);
        ASSERT_TRUE(resv.has_value());
        EXPECT_EQ(
            resv->Commit({MakeEntry(OpType::PUT_END, "default", "k1")}).error(),
            ErrorCode::INVALID_PARAMS);
    }

    {
        auto resv = journal.Reserve(1);
        ASSERT_TRUE(resv.has_value());
        EXPECT_EQ(resv->Commit({MakeEntry(OpType::PUT_END, "default", "k1"),
                                MakeEntry(OpType::PUT_END, "default", "k2")})
                      .error(),
                  ErrorCode::INVALID_PARAMS);
    }

    // Verify full batch capacity is still available (zero leaked waiting
    // slots).
    auto full_resv = journal.Reserve(cfg.max_entries_per_batch);
    ASSERT_TRUE(full_resv.has_value());
    auto last_seq =
        full_resv->Commit({MakeEntry(OpType::PUT_END, "default", "ok1"),
                           MakeEntry(OpType::PUT_END, "default", "ok2")});
    ASSERT_TRUE(last_seq.has_value());

    auto durable_promise = std::make_shared<std::promise<ErrorCode>>();
    auto durable_future = durable_promise->get_future();
    [[maybe_unused]] auto wait_handle =
        journal.AwaitDurable(last_seq.value())
            .thenValue([durable_promise](ErrorCode err) {
                durable_promise->set_value(err);
            });
    ASSERT_EQ(durable_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(durable_future.get(), ErrorCode::OK);

    journal.Stop();
}

TEST(HaJournalTest, MultiTenantValidationRunsBeforeReserve) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.multi_tenant = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);

    auto bad = journal.Append(MakeEntry(OpType::PUT_END, "\x01invalid", "k1"));
    ASSERT_FALSE(bad.has_value());
    EXPECT_EQ(bad.error(), ErrorCode::TENANT_NOT_REGISTERED);

    auto batch_resv = journal.Reserve(2);
    ASSERT_TRUE(batch_resv.has_value());
    auto bad_batch =
        batch_resv->Commit({MakeEntry(OpType::PUT_END, "tenant_a", "k1"),
                            MakeEntry(OpType::PUT_END, "\x01invalid", "k2")});
    ASSERT_FALSE(bad_batch.has_value());
    EXPECT_EQ(bad_batch.error(), ErrorCode::TENANT_NOT_REGISTERED);

    auto ok = journal.Append(MakeEntry(OpType::PUT_END, "tenant_a", "k1"));
    ASSERT_TRUE(ok.has_value());
    EXPECT_GT(ok.value(), 0u);

    // Even after Stop(), Append() validates tenant before hitting Reserve().
    journal.Stop();
    auto bad_after_stop =
        journal.Append(MakeEntry(OpType::PUT_END, "\x01invalid", "k2"));
    ASSERT_FALSE(bad_after_stop.has_value());
    EXPECT_EQ(bad_after_stop.error(), ErrorCode::TENANT_NOT_REGISTERED);
}

TEST(HaJournalTest, AwaitDurableUnblocksOnStopWhileWriteBlocked) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);

    backend->BlockWrites();
    std::thread stopper;
    BlockedWriteGuard guard{.backend = backend, .thread_to_join = &stopper};

    auto seq = journal.Append(MakeEntry(OpType::PUT_END, "default", "k_stop"));
    ASSERT_TRUE(seq.has_value());

    auto wait_promise = std::make_shared<std::promise<ErrorCode>>();
    auto wait_future = wait_promise->get_future();
    [[maybe_unused]] auto wait_handle =
        journal.AwaitDurable(seq.value())
            .thenValue([wait_promise](ErrorCode err) {
                wait_promise->set_value(err);
            });

    // Synchronize unambiguously on the in-flight backend write before stopping.
    ASSERT_TRUE(backend->WaitUntilWriteEntered());

    // Stop() fails pending durability waiters with
    // UNAVAILABLE_IN_CURRENT_STATUS before joining the writer thread, so
    // AwaitDurable() must resolve while the backend write is still blocked.
    stopper = std::thread([&] { journal.Stop(); });

    ASSERT_EQ(wait_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(wait_future.get(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(HaJournalTest, RequestStopCancelsWaitButDrainsLateDurableCallback) {
    using namespace std::chrono_literals;
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    HaJournal journal(cfg);
    ASSERT_EQ(journal.Prepare(backend), ErrorCode::OK);
    backend->BlockWrites(/*fail_first=*/true);
    std::promise<void> signaled;
    auto signal = signaled.get_future();
    std::thread stopper;
    BlockedWriteGuard guard{.backend = backend, .thread_to_join = &stopper};

    auto durable = std::make_shared<std::promise<uint64_t>>();
    auto callback = durable->get_future();
    auto seq = journal.Append(MakeEntry(OpType::PUT_END, "default", "late"),
                              [durable](const OpLogEntry& entry) {
                                  durable->set_value(entry.sequence_id);
                              });
    ASSERT_TRUE(seq.has_value());
    ASSERT_EQ(journal.Start(), ErrorCode::OK);
    ASSERT_TRUE(backend->WaitUntilWriteEntered());
    // A retry pauses admission but the writer is already running.
    ASSERT_EQ(journal.Start(), ErrorCode::OK);
    auto result = std::make_shared<std::promise<ErrorCode>>();
    auto waiter = result->get_future();
    [[maybe_unused]] auto handle = journal.AwaitDurable(*seq).thenValue(
        [result](ErrorCode error) { result->set_value(error); });

    // Neither signaling nor cancelling the wait can depend on backend I/O.
    stopper = std::thread([&] {
        journal.RequestStop();
        signaled.set_value();
    });
    ASSERT_EQ(signal.wait_for(5s), std::future_status::ready);
    ASSERT_EQ(waiter.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(waiter.get(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(callback.wait_for(0s), std::future_status::timeout);
    backend->ReleaseWrites();
    journal.Stop();
    ASSERT_EQ(callback.wait_for(0s), std::future_status::ready);
    EXPECT_EQ(callback.get(), *seq);
    EXPECT_EQ(journal.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(HaJournalTest, TerminalCallbackCachedBeforeInitAndUnblocksAwaitDurable) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);

    // Register terminal callback before Initialize() to verify caching.
    auto terminal_promise =
        std::make_shared<std::promise<OrderedOpLogWriterTerminalState>>();
    auto terminal_future = terminal_promise->get_future();
    journal.SetTerminalCallback(
        [terminal_promise](const OrderedOpLogWriterTerminalState& state) {
            terminal_promise->set_value(state);
        });

    ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);

    backend->FailNextTxns(ErrorCode::ETCD_TRANSACTION_FAIL);

    auto seq = journal.Append(MakeEntry(OpType::PUT_END, "default", "fenced"));
    ASSERT_TRUE(seq.has_value());

    auto wait_promise = std::make_shared<std::promise<ErrorCode>>();
    auto wait_future = wait_promise->get_future();
    [[maybe_unused]] auto wait_handle =
        journal.AwaitDurable(seq.value())
            .thenValue([wait_promise](ErrorCode err) {
                wait_promise->set_value(err);
            });

    ASSERT_EQ(wait_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(wait_future.get(), ErrorCode::ETCD_TRANSACTION_FAIL);

    ASSERT_EQ(terminal_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    const auto terminal_state = terminal_future.get();
    EXPECT_EQ(terminal_state.error, ErrorCode::ETCD_TRANSACTION_FAIL);
    EXPECT_EQ(terminal_state.reason, OrderedOpLogWriterTerminalReason::kFenced);

    journal.Stop();
}

TEST(HaJournalTest, PruningWorkerMonotonicStopLatch) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    {
        HaJournal journal(cfg);
        ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);
        journal.RequestStop();
        EXPECT_EQ(journal.StartPruning(16, 100),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        journal.Stop();
    }

    {
        HaJournal journal(cfg);
        ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);
        EXPECT_EQ(journal.StartPruning(0, 100), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(journal.StartPruning(16, 100), ErrorCode::OK);
        journal.Stop();
        EXPECT_EQ(journal.StartPruning(16, 100),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
}

TEST(OrderedOpLogWriterPipelineTest, DecoupledPendingQueueAndByteCapSealing) {
    std::mutex mu;
    std::condition_variable cv;
    bool block_writes = true;
    bool first_blocked = false;
    std::vector<OpLogBatchRecord> written;

    OrderedOpLogWriterConfig cfg;
    cfg.max_entries_per_batch = 4;
    cfg.max_pending_entries = 10;
    cfg.max_batch_bytes = 200;

    OrderedOpLogWriter writer(
        cfg,
        MakeFnCommitter([&](const OpLogBatchRecord& batch,
                            const DurablePrefix& expected_prefix) -> ErrorCode {
            std::unique_lock<std::mutex> lock(mu);
            EXPECT_EQ(batch.batch_id, expected_prefix.batch_id + 1);
            EXPECT_EQ(batch.first_seq, expected_prefix.last_seq + 1);
            first_blocked = true;
            cv.notify_all();
            cv.wait(lock, [&] { return !block_writes; });
            written.push_back(batch);
            cv.notify_all();
            return ErrorCode::OK;
        }));
    std::shared_ptr<void> unblock_guard(nullptr, [&](void*) {
        std::lock_guard<std::mutex> lock(mu);
        block_writes = false;
        cv.notify_all();
    });
    writer.Start();

    // First entry triggers write 1 and blocks in writer_thread.
    auto r0 = writer.Reserve();
    ASSERT_TRUE(r0.has_value());
    auto p0 = writer.Commit(
        std::move(*r0),
        MakeEntry(OpType::PUT_END, "default", "k0", std::string(120, 'a')),
        nullptr);
    ASSERT_TRUE(p0.has_value());
    {
        std::unique_lock<std::mutex> lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                [&] { return first_blocked; }));
    }

    // With max_pending_entries=10 > max_entries_per_batch=4, 10 additional
    // entries are admitted while write 1 is blocked, and the 11th is rejected.
    uint64_t last_seq = p0->sequence_id();
    for (int i = 1; i <= 10; ++i) {
        auto r = writer.Reserve();
        ASSERT_TRUE(r.has_value()) << "i=" << i;
        auto p = writer.Commit(
            std::move(*r),
            MakeEntry(OpType::PUT_END, "default", "k" + std::to_string(i),
                      std::string(120, 'x')),
            nullptr);
        ASSERT_TRUE(p.has_value());
        last_seq = p->sequence_id();
    }
    auto overflow = writer.Reserve();
    ASSERT_FALSE(overflow.has_value());
    EXPECT_EQ(overflow.error(), ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);

    {
        std::lock_guard<std::mutex> lock(mu);
        block_writes = false;
    }
    cv.notify_all();

    auto done = std::make_shared<std::promise<ErrorCode>>();
    auto fut = done->get_future();
    [[maybe_unused]] auto w = writer.AwaitDurable(last_seq).thenValue(
        [done](ErrorCode err) { done->set_value(err); });
    ASSERT_EQ(fut.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(fut.get(), ErrorCode::OK);
    writer.Stop();

    // Each 120B payload entry is ~145 estimated bytes, so max_batch_bytes=200
    // seals 1 entry per batch rather than merging all 10 into 3 batches.
    EXPECT_EQ(written.size(), 11u);
}

TEST(OrderedOpLogWriterPipelineTest,
     LingerCoalescesAndFlushesOnFullOrGracefulDrain) {
    std::mutex mu;
    std::condition_variable cv;
    std::vector<size_t> batch_sizes;

    OrderedOpLogWriterConfig cfg;
    cfg.max_entries_per_batch = 4;
    cfg.max_pending_entries = 16;
    cfg.batch_linger = std::chrono::milliseconds(5000);

    OrderedOpLogWriter writer(
        cfg, MakeFnCommitter([&](const OpLogBatchRecord& batch,
                                 const DurablePrefix&) -> ErrorCode {
            std::lock_guard<std::mutex> lock(mu);
            batch_sizes.push_back(batch.entries.size());
            cv.notify_all();
            return ErrorCode::OK;
        }));
    writer.Start();

    // Filling max_entries_per_batch=4 flushes immediately despite 5s linger.
    uint64_t seq4 = 0;
    for (int i = 0; i < 4; ++i) {
        auto r = writer.Reserve();
        ASSERT_TRUE(r.has_value());
        auto p = writer.Commit(
            std::move(*r),
            MakeEntry(OpType::PUT_END, "default", "full_" + std::to_string(i)),
            nullptr);
        ASSERT_TRUE(p.has_value());
        seq4 = p->sequence_id();
    }
    auto p_full = std::make_shared<std::promise<ErrorCode>>();
    auto f_full = p_full->get_future();
    [[maybe_unused]] auto w1 = writer.AwaitDurable(seq4).thenValue(
        [p_full](ErrorCode err) { p_full->set_value(err); });
    ASSERT_EQ(f_full.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(f_full.get(), ErrorCode::OK);

    // Partial entry waits in linger until RequestGracefulDrain() forces flush.
    auto r_partial = writer.Reserve();
    ASSERT_TRUE(r_partial.has_value());
    auto p_partial =
        writer.Commit(std::move(*r_partial),
                      MakeEntry(OpType::PUT_END, "default", "tail"), nullptr);
    ASSERT_TRUE(p_partial.has_value());
    auto p_tail = std::make_shared<std::promise<ErrorCode>>();
    auto f_tail = p_tail->get_future();
    [[maybe_unused]] auto w2 =
        writer.AwaitDurable(p_partial->sequence_id())
            .thenValue([p_tail](ErrorCode err) { p_tail->set_value(err); });
    writer.RequestGracefulDrain();
    ASSERT_EQ(f_tail.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(f_tail.get(), ErrorCode::OK);
    writer.Stop();

    ASSERT_EQ(batch_sizes.size(), 2u);
    EXPECT_EQ(batch_sizes[0], 4u);
    EXPECT_EQ(batch_sizes[1], 1u);
}

TEST(OrderedOpLogWriterPipelineTest,
     TwoStagePipelineRunsStage1ConcurrentlyAndCommitsStrictlyInOrder) {
    std::mutex mu;
    std::condition_variable cv;
    int active_prepares = 0;
    int peak_prepares = 0;
    bool batch1_release = false;
    int completed_later_batches = 0;
    std::vector<uint64_t> committed_batch_ids;

    OrderedOpLogWriterConfig cfg;
    cfg.max_entries_per_batch = 2;
    cfg.max_pending_entries = 16;
    cfg.max_inflight_batches = 4;

    class ConcurrentPrepareTxn final : public OpLogBatchWriteTxn {
       public:
        ConcurrentPrepareTxn(uint64_t expected_batch_id, std::mutex& mu,
                             std::vector<uint64_t>& committed_batch_ids)
            : expected_batch_id_(expected_batch_id),
              mu_(mu),
              committed_batch_ids_(committed_batch_ids) {}

        ErrorCode Commit(const OpLogBatchRecord& batch,
                         const DurablePrefix& expected) override {
            EXPECT_EQ(expected_batch_id_, batch.batch_id);
            EXPECT_EQ(batch.batch_id, expected.batch_id + 1);
            EXPECT_EQ(batch.first_seq, expected.last_seq + 1);
            std::lock_guard<std::mutex> lock(mu_);
            committed_batch_ids_.push_back(batch.batch_id);
            return ErrorCode::OK;
        }

       private:
        uint64_t expected_batch_id_;
        std::mutex& mu_;
        std::vector<uint64_t>& committed_batch_ids_;
    };

    class ConcurrentPrepareCommitter final : public OpLogBatchCommitter {
       public:
        ConcurrentPrepareCommitter(std::mutex& mu, std::condition_variable& cv,
                                   int& active_prepares, int& peak_prepares,
                                   bool& batch1_release,
                                   int& completed_later_batches,
                                   std::vector<uint64_t>& committed_batch_ids)
            : mu_(mu),
              cv_(cv),
              active_prepares_(active_prepares),
              peak_prepares_(peak_prepares),
              batch1_release_(batch1_release),
              completed_later_batches_(completed_later_batches),
              committed_batch_ids_(committed_batch_ids) {}

        tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode> Prepare(
            const OpLogBatchRecord& batch) override {
            std::unique_lock<std::mutex> lock(mu_);
            ++active_prepares_;
            peak_prepares_ = std::max(peak_prepares_, active_prepares_);
            cv_.notify_all();
            if (batch.batch_id == 1) {
                // Hold batch 1 in Stage 1 until batches 2 and 3 finish Stage 1
                // out-of-order, proving concurrent uploads and ordered Stage-2
                // commits.
                cv_.wait(lock, [&] { return batch1_release_; });
            } else {
                ++completed_later_batches_;
                if (completed_later_batches_ >= 2) {
                    batch1_release_ = true;
                    cv_.notify_all();
                }
            }
            --active_prepares_;
            return std::make_unique<ConcurrentPrepareTxn>(batch.batch_id, mu_,
                                                          committed_batch_ids_);
        }

       private:
        std::mutex& mu_;
        std::condition_variable& cv_;
        int& active_prepares_;
        int& peak_prepares_;
        bool& batch1_release_;
        int& completed_later_batches_;
        std::vector<uint64_t>& committed_batch_ids_;
    };

    OrderedOpLogWriter writer(
        cfg, std::make_unique<ConcurrentPrepareCommitter>(
                 mu, cv, active_prepares, peak_prepares, batch1_release,
                 completed_later_batches, committed_batch_ids));
    std::shared_ptr<void> release_guard(nullptr, [&](void*) {
        std::lock_guard<std::mutex> lock(mu);
        batch1_release = true;
        cv.notify_all();
    });
    writer.Start();

    // Commit 8 entries as four 2-entry groups so batches 1..4 are sealed
    // immediately into the 4 pipeline slots.
    uint64_t last_seq = 0;
    for (int b = 0; b < 4; ++b) {
        auto r = writer.ReserveBatch(2);
        ASSERT_TRUE(r.has_value());
        std::vector<OpLogEntry> entries{
            MakeEntry(OpType::PUT_END, "default",
                      "b" + std::to_string(b) + "a"),
            MakeEntry(OpType::PUT_END, "default",
                      "b" + std::to_string(b) + "b"),
        };
        auto handles =
            writer.CommitBatch(std::move(*r), std::move(entries), nullptr);
        ASSERT_TRUE(handles.has_value());
        last_seq = handles->back().sequence_id();
    }

    auto done = std::make_shared<std::promise<ErrorCode>>();
    auto fut = done->get_future();
    [[maybe_unused]] auto w = writer.AwaitDurable(last_seq).thenValue(
        [done](ErrorCode err) { done->set_value(err); });
    ASSERT_EQ(fut.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(fut.get(), ErrorCode::OK);
    writer.Stop();

    EXPECT_GE(peak_prepares, 2);
    EXPECT_EQ(committed_batch_ids, (std::vector<uint64_t>{1, 2, 3, 4}));
}

TEST(OrderedOpLogWriterPipelineTest,
     PipelineRetriesStage2WithoutReuploadAndCleansOrphansOnFence) {
    std::mutex mu;
    std::condition_variable cv;
    std::map<uint64_t, int> prepare_counts;
    int batch1_commit_attempts = 0;
    bool batch3_prepared = false;
    std::vector<uint64_t> cleaned_batch_ids;

    OrderedOpLogWriterConfig cfg;
    cfg.max_entries_per_batch = 1;
    cfg.max_pending_entries = 8;
    cfg.max_inflight_batches = 4;

    class RetryAndFenceTxn final : public OpLogBatchWriteTxn {
       public:
        RetryAndFenceTxn(uint64_t batch_id, std::mutex& mu,
                         std::condition_variable& cv,
                         int& batch1_commit_attempts, bool& batch3_prepared,
                         std::vector<uint64_t>& cleaned_batch_ids)
            : batch_id_(batch_id),
              mu_(mu),
              cv_(cv),
              batch1_commit_attempts_(batch1_commit_attempts),
              batch3_prepared_(batch3_prepared),
              cleaned_batch_ids_(cleaned_batch_ids) {}

        ~RetryAndFenceTxn() override {
            if (!committed_) {
                std::lock_guard<std::mutex> lock(mu_);
                cleaned_batch_ids_.push_back(batch_id_);
            }
        }

        ErrorCode Commit(const OpLogBatchRecord& batch,
                         const DurablePrefix&) override {
            std::unique_lock<std::mutex> lock(mu_);
            if (batch.batch_id == 1) {
                ++batch1_commit_attempts_;
                if (batch1_commit_attempts_ == 1) {
                    // Retryable Stage-2 error: must retry commit without
                    // re-running Stage-1 prepare.
                    return ErrorCode::ETCD_OPERATION_ERROR;
                }
                committed_ = true;
                return ErrorCode::OK;
            }
            // Wait for batch 3 to be pre-staged before fencing batch 2 so
            // batch 3 must be cleaned up via RAII as an uncommitted orphan.
            cv_.wait_for(lock, std::chrono::seconds(5),
                         [&] { return batch3_prepared_; });
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }

       private:
        uint64_t batch_id_;
        std::mutex& mu_;
        std::condition_variable& cv_;
        int& batch1_commit_attempts_;
        bool& batch3_prepared_;
        std::vector<uint64_t>& cleaned_batch_ids_;
        bool committed_{false};
    };

    class RetryAndFenceCommitter final : public OpLogBatchCommitter {
       public:
        RetryAndFenceCommitter(std::mutex& mu, std::condition_variable& cv,
                               std::map<uint64_t, int>& prepare_counts,
                               int& batch1_commit_attempts,
                               bool& batch3_prepared,
                               std::vector<uint64_t>& cleaned_batch_ids)
            : mu_(mu),
              cv_(cv),
              prepare_counts_(prepare_counts),
              batch1_commit_attempts_(batch1_commit_attempts),
              batch3_prepared_(batch3_prepared),
              cleaned_batch_ids_(cleaned_batch_ids) {}

        tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode> Prepare(
            const OpLogBatchRecord& batch) override {
            std::lock_guard<std::mutex> lock(mu_);
            ++prepare_counts_[batch.batch_id];
            if (batch.batch_id == 3) {
                batch3_prepared_ = true;
                cv_.notify_all();
            }
            return std::make_unique<RetryAndFenceTxn>(
                batch.batch_id, mu_, cv_, batch1_commit_attempts_,
                batch3_prepared_, cleaned_batch_ids_);
        }

       private:
        std::mutex& mu_;
        std::condition_variable& cv_;
        std::map<uint64_t, int>& prepare_counts_;
        int& batch1_commit_attempts_;
        bool& batch3_prepared_;
        std::vector<uint64_t>& cleaned_batch_ids_;
    };

    auto terminal_promise =
        std::make_shared<std::promise<OrderedOpLogWriterTerminalState>>();
    auto terminal_future = terminal_promise->get_future();

    OrderedOpLogWriter writer(
        cfg,
        std::make_unique<RetryAndFenceCommitter>(
            mu, cv, prepare_counts, batch1_commit_attempts, batch3_prepared,
            cleaned_batch_ids),
        [terminal_promise](const OrderedOpLogWriterTerminalState& state) {
            terminal_promise->set_value(state);
        });
    std::shared_ptr<void> release_guard(nullptr, [&](void*) {
        std::lock_guard<std::mutex> lock(mu);
        batch3_prepared = true;
        cv.notify_all();
    });

    // Commit before Start() so batch-1 retry pausing admission cannot race
    // with Reserve() for i=2,3.
    for (int i = 1; i <= 3; ++i) {
        auto r = writer.Reserve();
        ASSERT_TRUE(r.has_value());
        ASSERT_TRUE(writer
                        .Commit(std::move(*r),
                                MakeEntry(OpType::PUT_END, "default",
                                          "p" + std::to_string(i)),
                                nullptr)
                        .has_value());
    }
    writer.Start();

    ASSERT_EQ(terminal_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    const auto terminal = terminal_future.get();
    EXPECT_EQ(terminal.reason, OrderedOpLogWriterTerminalReason::kFenced);
    EXPECT_EQ(terminal.durable_prefix.batch_id, 1u);
    writer.Stop();

    EXPECT_EQ(prepare_counts[1], 1);
    EXPECT_EQ(batch1_commit_attempts, 2);
    EXPECT_NE(std::find(cleaned_batch_ids.begin(), cleaned_batch_ids.end(), 3u),
              cleaned_batch_ids.end());
}

TEST(HaJournalTest, ValidatesUploadLimitEncodingAndExternalBodyRollback) {
    namespace fs = std::filesystem;
    auto write_and_wait = [](HaJournal& j, const char* k) {
        auto seq = j.Append(MakeEntry(OpType::PUT_END, "default", k, "v"));
        ASSERT_TRUE(seq.has_value());
        auto p = std::make_shared<std::promise<ErrorCode>>();
        auto f = p->get_future();
        [[maybe_unused]] auto w = j.AwaitDurable(*seq).thenValue(
            [p](ErrorCode e) { p->set_value(e); });
        ASSERT_EQ(f.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        ASSERT_EQ(f.get(), ErrorCode::OK);
    };

    auto b0 = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg{
        .enabled = true, .cluster_id = "lim", .max_inflight_uploads = 65};
    EXPECT_EQ(HaJournal(cfg).Prepare(b0), ErrorCode::INVALID_PARAMS);
    cfg.max_inflight_uploads = 64;
    EXPECT_EQ(HaJournal(cfg).Prepare(b0), ErrorCode::OK);

    for (auto enc :
         {OpLogBatchEncoding::kJsonV1, OpLogBatchEncoding::kBinaryV2}) {
        auto b = std::make_shared<InMemoryHaKvBackend>();
        HaJournal j(HaJournalConfig{
            .enabled = true, .cluster_id = "enc", .batch_encoding = enc});
        ASSERT_EQ(j.Initialize(b), ErrorCode::OK);
        write_and_wait(j, "k");
        j.Stop();
        std::string raw;
        ASSERT_EQ(b->Get(BuildBatchRecordKey("enc", 1), raw), ErrorCode::OK);
        EXPECT_EQ(enc == OpLogBatchEncoding::kJsonV1 ? '[' : 'M', raw.front());
    }

    const fs::path dir =
        fs::temp_directory_path() / ("ha_j_rb_" + std::to_string(getpid()));
    std::error_code ec;
    fs::create_directories(dir, ec);
    ASSERT_FALSE(ec);
    const char* old = std::getenv("MOONCAKE_SNAPSHOT_LOCAL_PATH");
    const std::optional<std::string> saved =
        old ? std::optional<std::string>(old) : std::nullopt;
    setenv("MOONCAKE_SNAPSHOT_LOCAL_PATH", dir.c_str(), 1);
    std::shared_ptr<void> guard(nullptr, [&](void*) {
        saved ? setenv("MOONCAKE_SNAPSHOT_LOCAL_PATH", saved->c_str(), 1)
              : unsetenv("MOONCAKE_SNAPSHOT_LOCAL_PATH");
        std::error_code rm_ec;
        fs::remove_all(dir, rm_ec);
    });

    auto backend = std::make_shared<InMemoryHaKvBackend>();
    OpLogBatchPointer ptr;
    HaJournalConfig rb{.enabled = true,
                       .cluster_id = "rb",
                       .enable_external_body = true,
                       .external_body_threshold_bytes = 0,
                       .external_body_object_store_type = "local"};
    {
        HaJournal j(rb);
        ASSERT_EQ(j.Initialize(backend), ErrorCode::OK);
        write_and_wait(j, "k1");
        j.Stop();
        std::string raw;
        ASSERT_EQ(backend->Get(BuildBatchRecordKey("rb", 1), raw),
                  ErrorCode::OK);
        ASSERT_TRUE(DecodeOpLogBatchPointer(raw, &ptr));
        ASSERT_TRUE(fs::exists(dir / ptr.body_key));
    }
    rb.enable_external_body = false;
    HaJournal j(rb);
    ASSERT_EQ(j.Initialize(backend), ErrorCode::OK);
    write_and_wait(j, "k2");
    std::string raw;
    ASSERT_EQ(backend->Get(BuildBatchRecordKey("rb", 2), raw), ErrorCode::OK);
    EXPECT_FALSE(IsOpLogBatchPointer(raw));
    ASSERT_EQ(
        backend->Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("rb"), "1"),
        ErrorCode::OK);
    ASSERT_EQ(j.StartPruning(16, 100), ErrorCode::OK);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline &&
           backend->Get(BuildBatchRecordKey("rb", 1), raw) == ErrorCode::OK) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(backend->Get(BuildBatchRecordKey("rb", 1), raw),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    EXPECT_FALSE(fs::exists(dir / ptr.body_key));
    j.Stop();
}

TEST(HaJournalTest, ToleratesUnusableExternalStoreWhenExternalBodyDisabled) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg{
        .enabled = true,
        .cluster_id = "tolerate_store",
        .enable_external_body = false,
        .external_body_object_store_type = "invalid_store_type",
    };

    // Residual/unusable snapshot_object_store_type must not block pure-OpLog
    // startup when enable_external_body=false (matching StandbyController).
    {
        HaJournal journal(cfg);
        ASSERT_EQ(journal.Initialize(backend), ErrorCode::OK);
        auto seq =
            journal.Append(MakeEntry(OpType::PUT_END, "default", "k1", "v1"));
        ASSERT_TRUE(seq.has_value());
        auto done = std::make_shared<std::promise<ErrorCode>>();
        auto fut = done->get_future();
        [[maybe_unused]] auto w = journal.AwaitDurable(*seq).thenValue(
            [done](ErrorCode err) { done->set_value(err); });
        ASSERT_EQ(fut.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(fut.get(), ErrorCode::OK);
        journal.Stop();
    }

    // Enabling external offload with the same invalid store type still fails
    // closed.
    cfg.enable_external_body = true;
    EXPECT_EQ(HaJournal(cfg).Prepare(backend), ErrorCode::INVALID_PARAMS);

    // Historical MCOP pointers in etcd still fail closed on startup when the
    // external store could not be instantiated.
    auto mcop_backend = std::make_shared<InMemoryHaKvBackend>();
    ASSERT_EQ(mcop_backend->Put(BuildDurablePrefixKey("mcop_fail_closed"),
                                EncodeDurablePrefix({1, 1})),
              ErrorCode::OK);
    ASSERT_EQ(mcop_backend->Put(BuildBatchRecordKey("mcop_fail_closed", 1),
                                EncodeOpLogBatchPointer(
                                    {.batch_id = 1,
                                     .first_seq = 1,
                                     .last_seq = 1,
                                     .body_size = 64,
                                     .body_checksum = 1,
                                     .body_key = "mcop_fail_closed/1.mcob"})),
              ErrorCode::OK);
    HaJournalConfig mcop_cfg{
        .enabled = true,
        .cluster_id = "mcop_fail_closed",
        .enable_external_body = false,
        .external_body_object_store_type = "invalid_store_type",
    };
    EXPECT_EQ(HaJournal(mcop_cfg).Prepare(mcop_backend),
              ErrorCode::INTERNAL_ERROR);
}

}  // namespace
}  // namespace mooncake::test
