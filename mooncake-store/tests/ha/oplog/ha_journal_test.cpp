#include "ha/oplog/ha_journal.h"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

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

TEST(HaJournalTest, ExceedsBatchLimitTreatsZeroCapAsOneSlot) {
    HaJournalConfig zero_cfg;
    zero_cfg.enabled = true;
    zero_cfg.cluster_id = "test_cluster";
    zero_cfg.max_entries_per_batch = 0;
    HaJournal zero_journal(zero_cfg);
    EXPECT_FALSE(zero_journal.ExceedsBatchLimit(0));
    EXPECT_FALSE(zero_journal.ExceedsBatchLimit(1));
    EXPECT_TRUE(zero_journal.ExceedsBatchLimit(2));

    HaJournalConfig two_cfg = zero_cfg;
    two_cfg.max_entries_per_batch = 2;
    HaJournal two_journal(two_cfg);
    EXPECT_FALSE(two_journal.ExceedsBatchLimit(1));
    EXPECT_FALSE(two_journal.ExceedsBatchLimit(2));
    EXPECT_TRUE(two_journal.ExceedsBatchLimit(3));
}

}  // namespace
}  // namespace mooncake::test
